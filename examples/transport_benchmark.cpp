#include "common/limits.hpp"
#include "store/heap_store.hpp"
#include "transport/client.hpp"
#include "transport/server.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

volatile std::sig_atomic_t keep_running = 1;
constexpr std::uint64_t default_max_bytes = 1024 * 1024;
constexpr std::uint64_t default_server_block_bytes = 8 * 1024 * 1024;
const std::string block_name = "benchmark";

void handle_signal(int) {
    keep_running = 0;
}

std::uint64_t parse_positive(const char* value, const char* name,
                             std::uint64_t maximum) {
    std::size_t parsed_characters = 0;
    const std::string input(value);
    const auto parsed = std::stoull(input, &parsed_characters);
    if (parsed_characters != input.size() || parsed == 0 || parsed > maximum) {
        throw std::invalid_argument(std::string(name) + " must be between 1 and " +
                                    std::to_string(maximum));
    }
    return parsed;
}

std::uint16_t parse_port(const char* value) {
    const auto parsed = parse_positive(value, "port", 65535);
    return static_cast<std::uint16_t>(parsed);
}

std::vector<std::uint64_t> sizes_up_to(std::uint64_t maximum) {
    if (maximum < 8) {
        throw std::invalid_argument("maximum payload size must be at least 8 bytes");
    }
    const std::vector<std::uint64_t> candidates = {
        8, 64, 512, 4096, 65536, 1024 * 1024, 8 * 1024 * 1024
    };
    std::vector<std::uint64_t> sizes;
    for (const auto size : candidates) {
        if (size <= maximum) {
            sizes.push_back(size);
        }
    }
    if (sizes.empty() || sizes.back() != maximum) {
        sizes.push_back(maximum);
    }
    return sizes;
}

template <typename Operation, typename Validate>
std::vector<double> measure(Operation operation, Validate validate,
                            std::uint64_t warmup, std::uint64_t iterations,
                            std::uint64_t operations_per_sample) {
    for (std::uint64_t i = 0; i < warmup; ++i) {
        decltype(operation()) result{};
        for (std::uint64_t j = 0; j < operations_per_sample; ++j) {
            result = operation();
        }
        validate(result);
    }

    std::vector<double> samples;
    samples.reserve(static_cast<std::size_t>(iterations));
    for (std::uint64_t i = 0; i < iterations; ++i) {
        decltype(operation()) result{};
        const auto start = std::chrono::steady_clock::now();
        for (std::uint64_t j = 0; j < operations_per_sample; ++j) {
            result = operation();
        }
        const auto stop = std::chrono::steady_clock::now();
        validate(result);
        samples.push_back(
            std::chrono::duration<double, std::micro>(stop - start).count() /
            static_cast<double>(operations_per_sample));
    }
    return samples;
}

double percentile(const std::vector<double>& sorted, double fraction) {
    const auto rank = static_cast<std::size_t>(
        std::ceil(fraction * static_cast<double>(sorted.size())));
    return sorted[std::max<std::size_t>(rank, 1) - 1];
}

void print_row(const std::string& mode, const std::string& operation,
               std::uint64_t bytes, std::uint64_t warmup,
               std::uint64_t iterations, std::uint64_t operations_per_sample,
               const std::vector<double>& samples) {
    auto sorted = samples;
    std::sort(sorted.begin(), sorted.end());
    double total_us = 0.0;
    for (const auto sample : samples) {
        total_us += sample;
    }
    const double mean_us = total_us / static_cast<double>(samples.size());
    const double operations_per_second =
        static_cast<double>(iterations) * 1000000.0 / total_us;
    const double mebibytes_per_second =
        static_cast<double>(bytes) * static_cast<double>(iterations) /
        total_us * 1000000.0 / (1024.0 * 1024.0);

    std::cout << mode << ',' << operation << ',' << bytes << ',' << warmup << ','
              << iterations << ',' << operations_per_sample << ','
              << std::fixed << std::setprecision(3)
              << mean_us << ',' << percentile(sorted, 0.50) << ','
              << percentile(sorted, 0.95) << ',' << percentile(sorted, 0.99)
              << ',' << operations_per_second << ',' << mebibytes_per_second
              << '\n';
}

std::string payload_for(std::uint64_t size) {
    std::string payload(static_cast<std::size_t>(size), '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 31 + 17) & 0xff);
    }
    return payload;
}

template <typename Put, typename Get>
void benchmark_mode(const std::string& mode, Put put, Get get,
                    std::uint64_t warmup, std::uint64_t iterations,
                    std::uint64_t maximum_bytes) {
    for (const auto size : sizes_up_to(maximum_bytes)) {
        const auto payload = payload_for(size);
        const auto operations_per_sample =
            mode == "local_heap"
                ? std::max<std::uint64_t>(
                      1, std::min<std::uint64_t>(1000, 1024 * 1024 / size))
                : 1;
        const auto write_samples = measure(
            [&] {
                put(payload);
                return true;
            },
            [](bool succeeded) {
                if (!succeeded) {
                    throw std::runtime_error("write operation failed");
                }
            },
            warmup, iterations, operations_per_sample);
        if (get(size) != payload) {
            throw std::runtime_error("write verification failed");
        }
        print_row(mode, "put", size, warmup, iterations,
                  operations_per_sample, write_samples);

        const auto read_samples = measure(
            [&] { return get(size); },
            [&payload](const std::string& result) {
                if (result != payload) {
                    throw std::runtime_error("read verification failed");
                }
            },
            warmup, iterations, operations_per_sample);
        print_row(mode, "get", size, warmup, iterations,
                  operations_per_sample, read_samples);
    }
}

void print_csv_header() {
    std::cout << "mode,operation,bytes,warmup_batches,samples,"
                 "operations_per_sample,mean_us,p50_us,p95_us,p99_us,"
                 "ops_per_second,mib_per_second\n";
}

void run_self(std::uint64_t iterations, std::uint64_t warmup,
              std::uint64_t maximum_bytes) {
    const auto block_size = maximum_bytes;
    pgaslite::HeapStore store;
    store.create_block(block_name, block_size);
    pgaslite::Server server(store, "127.0.0.1", 0);
    server.start();
    pgaslite::Client client;
    print_csv_header();

    benchmark_mode(
        "local_heap",
        [&](const std::string& bytes) { store.write(block_name, 0, bytes); },
        [&](std::uint64_t size) {
            std::string result;
            store.read(block_name, 0, size, &result);
            return result;
        },
        warmup, iterations, maximum_bytes);

    benchmark_mode(
        "grpc_loopback",
        [&](const std::string& bytes) {
            client.put("127.0.0.1", server.port(), block_name, 0, bytes);
        },
        [&](std::uint64_t size) {
            return client.get("127.0.0.1", server.port(), block_name, 0, size);
        },
        warmup, iterations, maximum_bytes);
    server.stop();
}

void run_server(const std::string& address, std::uint16_t port,
                std::uint64_t block_size) {
    if (block_size > pgaslite::max_transfer_size) {
        throw std::invalid_argument("server block size exceeds transport limit");
    }
    pgaslite::HeapStore store;
    store.create_block(block_name, block_size);
    pgaslite::Server server(store, address, port);
    server.start();
    std::cout << "Ready at " << address << ':' << server.port()
              << " with block size " << block_size << " bytes. Press Ctrl+C to stop.\n";
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);
    while (keep_running) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    server.stop();
}

void run_client(const std::string& host, std::uint16_t port,
                std::uint64_t iterations, std::uint64_t warmup,
                std::uint64_t maximum_bytes) {
    pgaslite::Client client;
    print_csv_header();
    benchmark_mode(
        "grpc_peer",
        [&](const std::string& bytes) {
            client.put(host, port, block_name, 0, bytes);
        },
        [&](std::uint64_t size) {
            return client.get(host, port, block_name, 0, size);
        },
        warmup, iterations, maximum_bytes);
}

}

int main(int argc, char** argv) {
    try {
        if (argc >= 2 && std::string(argv[1]) == "self") {
            if (argc > 5) {
                throw std::invalid_argument(
                    "Usage: pgaslite_transport_benchmark self [iterations] [warmup] [max-bytes]");
            }
            const auto iterations =
                argc > 2 ? parse_positive(argv[2], "iterations", 1000000) : 100;
            const auto warmup =
                argc > 3 ? parse_positive(argv[3], "warmup", 1000000) : 20;
            const auto maximum_bytes =
                argc > 4 ? parse_positive(argv[4], "max-bytes",
                                          pgaslite::max_transfer_size)
                         : default_max_bytes;
            run_self(iterations, warmup, maximum_bytes);
            return 0;
        }

        if (argc >= 2 && std::string(argv[1]) == "server") {
            if (argc < 4 || argc > 5) {
                throw std::invalid_argument(
                    "Usage: pgaslite_transport_benchmark server <bind-address> <port> [block-bytes]");
            }
            const auto block_size =
                argc > 4 ? parse_positive(argv[4], "block-bytes",
                                          pgaslite::max_transfer_size)
                         : default_server_block_bytes;
            run_server(argv[2], parse_port(argv[3]), block_size);
            return 0;
        }

        if (argc >= 2 && std::string(argv[1]) == "client") {
            if (argc < 4 || argc > 7) {
                throw std::invalid_argument(
                    "Usage: pgaslite_transport_benchmark client <host> <port> [iterations] [warmup] [max-bytes]");
            }
            const auto iterations =
                argc > 4 ? parse_positive(argv[4], "iterations", 1000000) : 100;
            const auto warmup =
                argc > 5 ? parse_positive(argv[5], "warmup", 1000000) : 20;
            const auto maximum_bytes =
                argc > 6 ? parse_positive(argv[6], "max-bytes",
                                          pgaslite::max_transfer_size)
                         : default_max_bytes;
            run_client(argv[2], parse_port(argv[3]), iterations, warmup,
                       maximum_bytes);
            return 0;
        }

        throw std::invalid_argument(
            "Usage: pgaslite_transport_benchmark self [iterations] [warmup] [max-bytes]\n"
            "   or: pgaslite_transport_benchmark server <bind-address> <port> [block-bytes]\n"
            "   or: pgaslite_transport_benchmark client <host> <port> [iterations] [warmup] [max-bytes]");
    } catch (const std::exception& error) {
        std::cerr << "Benchmark error: " << error.what() << '\n';
        return 1;
    }
}
