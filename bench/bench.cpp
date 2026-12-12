// Latency and throughput of read, write and compare_exchange through the public API.
// Run one instance per process with the same --peers and a different --self:
//   pgaslite_bench --peers 10.0.0.1:7700,10.0.0.2:7700 --self 0 --op read --local 50 --csv out.csv
// Every process registers one block homed on itself; each operation targets either the
// block homed on this process (local) or one homed elsewhere (remote, chosen uniformly).
#include "pgaslite/pgaslite.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

enum Kind { read_op, write_op, cas_op };
const char* const kind_names[] = {"read", "write", "cas"};

struct Options {
    std::string mode = "grpc_only";
    std::vector<std::string> peers;
    std::size_t self = 0;
    std::string bind = "0.0.0.0";
    unsigned local = 50;          // percent of operations on the block homed on self
    unsigned mix = 95;            // percent of reads when --op mixed
    std::size_t size = 64;        // bytes per read/write
    std::size_t ops = 10000;
    std::size_t warmup = 1000;
    std::string op = "mixed";     // read | write | cas | mixed
    std::string csv;
};

const char* const usage =
    "Usage: pgaslite_bench --peers h:p,h:p,... --self N [options]\n"
    "  --op read|write|cas|mixed  operation (default mixed)\n"
    "  --mix PCT                  read percentage for --op mixed (default 95)\n"
    "  --local PCT                percentage of operations on the block homed on self (default 50)\n"
    "  --size BYTES               bytes per read/write (default 64; cas is always 8)\n"
    "  --ops N                    timed operations (default 10000)\n"
    "  --warmup N                 untimed operations before the timed section (default 1000)\n"
    "  --csv FILE                 append results; a header is written if the file is new\n"
    "  --mode grpc_only           access mode (default grpc_only)\n"
    "  --bind ADDR                address the server listens on (default 0.0.0.0)\n";

std::size_t parse_count(const std::string& flag, const std::string& text) {
    std::size_t used = 0;
    unsigned long long value = 0;
    try {
        value = std::stoull(text, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used == 0 || used != text.size() || text.front() == '-') {
        throw std::invalid_argument(flag + " expects a non-negative integer, got '" + text + "'");
    }
    return static_cast<std::size_t>(value);
}

unsigned parse_percent(const std::string& flag, const std::string& text) {
    const auto value = parse_count(flag, text);
    if (value > 100) {
        throw std::invalid_argument(flag + " must be 0..100");
    }
    return static_cast<unsigned>(value);
}

std::vector<std::string> split(const std::string& text, char separator) {
    std::vector<std::string> parts;
    std::stringstream stream(text);
    std::string part;
    while (std::getline(stream, part, separator)) {
        if (!part.empty()) {
            parts.push_back(part);
        }
    }
    return parts;
}

Options parse(int argc, char** argv) {
    Options options;
    bool have_self = false;
    for (int i = 1; i < argc; ++i) {
        const std::string flag = argv[i];
        if (flag == "--help" || flag == "-h") {
            std::cout << usage;
            std::exit(0);
        }
        if (i + 1 >= argc) {
            throw std::invalid_argument(flag + " needs a value");
        }
        const std::string value = argv[++i];
        if (flag == "--peers") {
            options.peers = split(value, ',');
        } else if (flag == "--self") {
            options.self = parse_count(flag, value);
            have_self = true;
        } else if (flag == "--local") {
            options.local = parse_percent(flag, value);
        } else if (flag == "--mix") {
            options.mix = parse_percent(flag, value);
        } else if (flag == "--size") {
            options.size = parse_count(flag, value);
        } else if (flag == "--ops") {
            options.ops = parse_count(flag, value);
        } else if (flag == "--warmup") {
            options.warmup = parse_count(flag, value);
        } else if (flag == "--op") {
            options.op = value;
        } else if (flag == "--csv") {
            options.csv = value;
        } else if (flag == "--mode") {
            options.mode = value;
        } else if (flag == "--bind") {
            options.bind = value;
        } else {
            throw std::invalid_argument("unknown flag " + flag);
        }
    }
    if (options.peers.empty() || !have_self) {
        throw std::invalid_argument("--peers and --self are required");
    }
    if (options.op != "read" && options.op != "write" && options.op != "cas" && options.op != "mixed") {
        throw std::invalid_argument("--op must be read, write, cas or mixed");
    }
    if (options.mode != "grpc_only" && options.mode != "shared_memory") {
        throw std::invalid_argument("--mode must be grpc_only or shared_memory");
    }
    if (options.size == 0 || options.ops == 0) {
        throw std::invalid_argument("--size and --ops must be positive");
    }
    return options;
}

struct Step {
    Kind kind;
    std::size_t home;
};

// Exactly round(count * percent / 100) entries are true, in random order.
std::vector<bool> exact_fraction(std::size_t count, unsigned percent, std::mt19937_64& rng) {
    const auto chosen = (count * percent + 50) / 100;
    std::vector<bool> flags(count, false);
    std::fill(flags.begin(), flags.begin() + static_cast<std::ptrdiff_t>(chosen), true);
    std::shuffle(flags.begin(), flags.end(), rng);
    return flags;
}

std::vector<Step> make_plan(const Options& options, std::size_t count, std::size_t processes,
                            std::mt19937_64& rng) {
    const auto local = exact_fraction(count, processes == 1 ? 100 : options.local, rng);
    const auto reads = exact_fraction(count, options.mix, rng);
    std::uniform_int_distribution<std::size_t> other(0, processes > 1 ? processes - 2 : 0);
    std::vector<Step> plan(count);
    for (std::size_t i = 0; i < count; ++i) {
        if (options.op == "read") {
            plan[i].kind = read_op;
        } else if (options.op == "write") {
            plan[i].kind = write_op;
        } else if (options.op == "cas") {
            plan[i].kind = cas_op;
        } else {
            plan[i].kind = reads[i] ? read_op : write_op;
        }
        if (local[i]) {
            plan[i].home = options.self;
        } else {
            const auto pick = other(rng);
            plan[i].home = pick < options.self ? pick : pick + 1;
        }
    }
    return plan;
}

class Runner {
    public:
        Runner(const Options& options, std::size_t processes)
            : options_(options),
              slot_((std::max<std::size_t>(options.size, 8) + 63) / 64 * 64),
              buffer_(options.size),
              expected_(processes, 0) {
            for (std::size_t i = 0; i < buffer_.size(); ++i) {
                buffer_[i] = static_cast<char>(i * 31 + options.self);
            }
            for (std::size_t home = 0; home < processes; ++home) {
                blocks_.push_back(pgaslite::register_block("bench-" + std::to_string(home), slot_ * processes, home));
            }
        }

        // Collective, so not done in a destructor: an error must not trigger it during unwinding.
        void release() {
            for (const auto block : blocks_) {
                pgaslite::release_block(block);
            }
            blocks_.clear();
        }

        Runner(const Runner&) = delete;
        Runner& operator=(const Runner&) = delete;

        void run(const Step& step) {
            const auto block = blocks_[step.home];
            const auto offset = slot_ * options_.self;
            switch (step.kind) {
                case read_op:
                    pgaslite::read(block, offset, buffer_.data(), buffer_.size());
                    break;
                case write_op:
                    pgaslite::write(block, offset, buffer_.data(), buffer_.size());
                    break;
                case cas_op: {
                    // Only this process touches its slot, so every CAS should succeed.
                    auto& expected = expected_[step.home];
                    const auto previous = pgaslite::compare_exchange(block, offset, expected, expected + 1);
                    expected = previous == expected ? expected + 1 : previous;
                    break;
                }
            }
        }

    private:
        const Options& options_;
        const std::size_t slot_;
        std::vector<char> buffer_;
        std::vector<std::uint64_t> expected_;
        std::vector<pgaslite::BlockHandle> blocks_;
};

struct Row {
    std::string op;
    std::string locality;
    std::size_t size;
    std::size_t ops;
    double p50_us;
    double p99_us;
    double mean_us;
    double ops_per_s;
};

double percentile(const std::vector<double>& sorted, double fraction) {
    const auto rank = static_cast<std::size_t>(std::ceil(fraction * static_cast<double>(sorted.size())));
    return sorted[std::max<std::size_t>(rank, 1) - 1];
}

// ops_per_s for a group is count / total time spent in that group's operations;
// for the "all" row it is count / wall-clock time of the timed section.
Row summarize(std::string op, std::string locality, std::size_t size, std::vector<double> samples,
              double seconds) {
    std::sort(samples.begin(), samples.end());
    double sum = 0;
    for (const auto sample : samples) {
        sum += sample;
    }
    if (seconds <= 0) {
        seconds = sum / 1e6;
    }
    return Row{std::move(op), std::move(locality), size, samples.size(), percentile(samples, 0.50),
               percentile(samples, 0.99), sum / static_cast<double>(samples.size()),
               seconds > 0 ? static_cast<double>(samples.size()) / seconds : 0.0};
}

const char* const csv_header = "mode,strategy,processes,self,op,locality,size,ops,p50_us,p99_us,mean_us,ops_per_s";

void write_csv(const Options& options, std::size_t processes, const std::vector<Row>& rows) {
    bool fresh = true;
    {
        std::ifstream existing(options.csv);
        fresh = !existing.good() || existing.peek() == std::ifstream::traits_type::eof();
    }
    std::ofstream out(options.csv, std::ios::app);
    if (!out) {
        throw std::runtime_error("cannot open " + options.csv);
    }
    if (fresh) {
        out << csv_header << '\n';
    }
    out << std::fixed;
    for (const auto& row : rows) {
        out << options.mode << ",baseline," << processes << ',' << options.self << ',' << row.op << ','
            << row.locality << ',' << row.size << ',' << row.ops << ',' << std::setprecision(2) << row.p50_us
            << ',' << row.p99_us << ',' << row.mean_us << ',' << std::setprecision(1) << row.ops_per_s << '\n';
    }
}

void print(const std::vector<Row>& rows) {
    std::cout << std::left << std::setw(7) << "op" << std::setw(8) << "where" << std::right << std::setw(8)
              << "size" << std::setw(8) << "ops" << std::setw(11) << "p50_us" << std::setw(11) << "p99_us"
              << std::setw(11) << "mean_us" << std::setw(12) << "ops/s" << '\n'
              << std::fixed;
    for (const auto& row : rows) {
        std::cout << std::left << std::setw(7) << row.op << std::setw(8) << row.locality << std::right
                  << std::setw(8) << row.size << std::setw(8) << row.ops << std::setprecision(2) << std::setw(11)
                  << row.p50_us << std::setw(11) << row.p99_us << std::setw(11) << row.mean_us
                  << std::setprecision(1) << std::setw(12) << row.ops_per_s << '\n';
    }
}

int run(const Options& options) {
    pgaslite::Config config;
    config.mode = options.mode == "shared_memory" ? pgaslite::AccessMode::shared_memory
                                                  : pgaslite::AccessMode::grpc_only;
    config.peers = options.peers;
    config.self = options.self;
    config.bind_address = options.bind;
    pgaslite::initialize(config);
    const auto processes = pgaslite::num_processes();
    if (processes == 1 && options.local < 100) {
        std::cerr << "note: one process, so every access is local\n";
    }

    std::vector<Row> rows;
    {
        Runner runner(options, processes);
        std::mt19937_64 rng(0x5eed + options.self);
        const auto warmup = make_plan(options, options.warmup, processes, rng);
        const auto plan = make_plan(options, options.ops, processes, rng);
        for (const auto& step : warmup) {
            runner.run(step);
        }

        // Indexed by kind * 2 + (remote ? 1 : 0).
        std::array<std::vector<double>, 6> samples;
        std::vector<double> all;
        all.reserve(plan.size());
        pgaslite::barrier();
        const auto start = Clock::now();
        for (const auto& step : plan) {
            const auto before = Clock::now();
            runner.run(step);
            const auto us = std::chrono::duration<double, std::micro>(Clock::now() - before).count();
            samples[step.kind * 2 + (step.home == options.self ? 0 : 1)].push_back(us);
            all.push_back(us);
        }
        const auto wall = std::chrono::duration<double>(Clock::now() - start).count();
        pgaslite::barrier();
        runner.release();

        for (int kind = read_op; kind <= cas_op; ++kind) {
            for (int remote = 0; remote < 2; ++remote) {
                auto& group = samples[kind * 2 + remote];
                if (!group.empty()) {
                    rows.push_back(summarize(kind_names[kind], remote ? "remote" : "local",
                                             kind == cas_op ? 8 : options.size, std::move(group), 0));
                }
            }
        }
        rows.push_back(summarize(options.op, "all", options.op == "cas" ? 8 : options.size, std::move(all), wall));
    }
    pgaslite::finalize();

    std::cout << "process " << options.self << " of " << processes << ", op " << options.op << ", local "
              << options.local << "%";
    if (options.op == "mixed") {
        std::cout << ", reads " << options.mix << "%";
    }
    std::cout << '\n';
    print(rows);
    if (!options.csv.empty()) {
        write_csv(options, processes, rows);
    }
    return 0;
}

}

int main(int argc, char** argv) {
    Options options;
    try {
        options = parse(argc, argv);
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << '\n' << usage;
        return 2;
    }
    try {
        return run(options);
    } catch (const std::exception& error) {
        std::cerr << "Error: " << error.what() << '\n';
        try {
            pgaslite::finalize();
        } catch (const std::exception&) {
        }
        return 1;
    }
}
