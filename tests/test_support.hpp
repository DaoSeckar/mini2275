#pragma once

#include "pgaslite/pgaslite.hpp"

#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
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

struct GroupOptions {
    // Processes the test stops or kills on purpose. They pass if they exit with 0 or are
    // killed by a signal, and once every other process has exited they are sent SIGKILL.
    std::vector<std::size_t> expendable;
    // Processes still running after this long are killed and the group fails (0: no limit).
    std::chrono::milliseconds limit{0};
};

// Forks one OS process per PGAS process and runs body(self) in each; returns true
// if all of them succeed. gRPC must not be initialized in the calling process.
inline bool run_group(std::size_t processes, const std::string& label,
                      const std::function<void(std::size_t self)>& body,
                      const GroupOptions& options = {}) {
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

    const auto expendable = [&](std::size_t self) {
        return std::find(options.expendable.begin(), options.expendable.end(), self) != options.expendable.end();
    };
    const auto deadline = std::chrono::steady_clock::now() + options.limit;
    std::vector<bool> done(processes, false);
    bool ok = true;
    for (;;) {
        bool others_done = true;
        for (std::size_t self = 0; self < processes; ++self) {
            if (done[self]) {
                continue;
            }
            int status = 0;
            const pid_t reaped = waitpid(children[self], &status, WNOHANG);
            if (reaped == 0) {
                others_done = others_done && expendable(self);
                continue;
            }
            done[self] = true;
            const bool exited_ok = reaped > 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0;
            const bool killed = reaped > 0 && WIFSIGNALED(status);
            ok = ok && (exited_ok || (expendable(self) && killed));
        }
        const bool expired = options.limit.count() > 0 && std::chrono::steady_clock::now() >= deadline;
        if (others_done || expired) {
            for (std::size_t self = 0; self < processes; ++self) {
                if (done[self]) {
                    continue;
                }
                if (!expendable(self)) {
                    std::cerr << label << ": process " << self << '/' << processes << " did not finish within "
                              << options.limit.count() << " ms\n";
                    ok = false;
                }
                kill(children[self], SIGKILL);
                int status = 0;
                waitpid(children[self], &status, 0);
            }
            return ok;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

inline std::uint16_t base_port() {
    return static_cast<std::uint16_t>(20000 + getpid() % 20000);
}

}
