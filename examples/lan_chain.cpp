#include "pgaslite/bootstrap.hpp"
#include <array>
#include <chrono>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>

namespace {
constexpr char message[] = "Hello Word";
constexpr std::uint64_t counter_offset = 0;
constexpr std::uint64_t ready_offset = 8;
constexpr std::uint64_t message_offset = 16;

unsigned number(const std::string& text, unsigned maximum, bool zero_allowed = false) {
    if (text.empty() || text.find_first_not_of("0123456789") != std::string::npos)
        throw std::invalid_argument("expected an unsigned integer");
    const auto value = std::stoul(text);
    if ((!zero_allowed && value == 0) || value > maximum)
        throw std::invalid_argument("number out of range");
    return static_cast<unsigned>(value);
}

const char* status_name(pgaslite::ProcessStatus status) {
    switch (status) {
        case pgaslite::ProcessStatus::unknown: return "unknown";
        case pgaslite::ProcessStatus::healthy: return "healthy";
        case pgaslite::ProcessStatus::corrupt: return "corrupt";
    }
    return "unknown";
}
const char* failure_name(pgaslite::ProcessFailure failure) {
    switch (failure) {
        case pgaslite::ProcessFailure::none: return "none";
        case pgaslite::ProcessFailure::timeout: return "timeout";
        case pgaslite::ProcessFailure::unavailable: return "unavailable";
        case pgaslite::ProcessFailure::invalid_response: return "invalid_response";
        case pgaslite::ProcessFailure::remote_error: return "remote_error";
    }
    return "unknown";
}
void print_states(std::ostream& out, const std::optional<std::size_t>& self) {
    for (const auto& peer : pgaslite::state_vector()) {
        out << "STATE observer=" << (self ? "p" + std::to_string(*self) : "unassigned")
            << " peer=p" << peer.rank << " endpoint=" << peer.endpoint
            << " status=" << status_name(peer.status) << " failure=" << failure_name(peer.last_failure)
            << " successes=" << peer.successful_operations << " failures=" << peer.failed_operations << std::endl;
    }
}

// Each destination has exactly one sender. Publish ready only after payload and
// counter writes are acknowledged by the destination's owner-side RPC handler.
void send(pgaslite::BlockHandle destination, std::uint64_t counter) {
    pgaslite::write(destination, message_offset, message, sizeof message);
    pgaslite::write(destination, counter_offset, &counter, sizeof counter);
    if (pgaslite::compare_exchange(destination, ready_offset, 0, 1) != 0)
        throw std::runtime_error("mailbox was already published");
}

void validate_message(pgaslite::BlockHandle block) {
    std::array<char, sizeof message> received{};
    pgaslite::read(block, message_offset, received.data(), received.size());
    if (std::string(received.data(), received.size()) != std::string(message, sizeof message))
        throw std::runtime_error("message bytes do not match Hello Word");
}
}

int main(int argc, char** argv) {
    std::optional<std::size_t> self;
    // Keep the membership listener alive until the runtime has finalized.
    std::unique_ptr<pgaslite::LanBootstrap> session;
    try {
        pgaslite::BootstrapConfig config;
        config.expected_processes = 6;
        config.startup_timeout = std::chrono::milliseconds(300000);
        std::optional<std::size_t> expected_rank;
        if (argc < 2 || (std::string(argv[1]) != "p0" && std::string(argv[1]) != "worker"))
            throw std::invalid_argument("Usage: pgaslite_lan_chain p0|worker --ip LAN_IP --membership-port PORT --data-port PORT [--count N | --bootstrap IP:PORT] [--expect-rank N] [--timeout-ms N] [--local-test]");
        config.coordinator = std::string(argv[1]) == "p0";
        for (int i = 2; i < argc; ++i) {
            const std::string option = argv[i];
            if (option == "--local-test") { config.allow_loopback = true; continue; }
            if (++i >= argc) throw std::invalid_argument("missing option value");
            const std::string value = argv[i];
            if (option == "--ip") config.lan_ip = value;
            else if (option == "--membership-port") config.membership_port = static_cast<std::uint16_t>(number(value, 65535));
            else if (option == "--data-port") config.data_port = static_cast<std::uint16_t>(number(value, 65535));
            else if (option == "--expect-rank") expected_rank = number(value, 63, true);
            else if (option == "--count") config.expected_processes = number(value, 64);
            else if (option == "--timeout-ms") config.startup_timeout = std::chrono::milliseconds(number(value, 300000));
            else if (option == "--bootstrap") {
                const auto colon = value.find(':');
                if (colon == std::string::npos) throw std::invalid_argument("bootstrap must be IPv4:port");
                config.bootstrap_ip = value.substr(0, colon);
                config.bootstrap_port = static_cast<std::uint16_t>(number(value.substr(colon + 1), 65535));
            } else throw std::invalid_argument("unknown option: " + option);
        }
        config.on_registered = [&](std::size_t rank) {
            self = rank;
            if (expected_rank && rank != *expected_rank)
                throw std::runtime_error("expected rank p" + std::to_string(*expected_rank) +
                    " but assigned p" + std::to_string(rank) + "; restart all processes in order");
            std::cout << "REGISTERED rank=" << rank << " membership=" << config.lan_ip << ':'
                      << config.membership_port << " data=" << config.lan_ip << ':' << config.data_port
                      << " (waiting for all processes)" << std::endl;
        };
        session = std::make_unique<pgaslite::LanBootstrap>(config);
        const auto result = session->start();
        self = pgaslite::process_id();
        const auto rank = *self;
        const auto count = result.blocks.size();
        if (count < 2) throw std::runtime_error("message chain needs at least two processes");
        const auto own = result.blocks[rank];
        const auto metadata = pgaslite::block_metadata(own);
        std::cout << "RUNNING rank=" << rank << " run=" << result.run_id << " digest=" << result.roster_digest << std::endl;
        std::cout << "BLOCK process=p" << rank << " name=process/" << rank << "/memory"
                  << " handle=" << own.id << " owner=p" << metadata.home << " size=" << metadata.size
                  << " endpoint=" << result.runtime.peers[rank] << " replicas=";
        for (auto replica : metadata.replicas) std::cout << 'p' << replica << ' ';
        std::cout << "version=" << metadata.version << std::endl;
        std::cout << "LAYOUT counter=0..7 ready=8..15 message=16..26 (byte offsets)" << std::endl;

        // All blocks are initially zero-filled. Ensure everyone has printed its
        // block information before any process publishes a message.
        pgaslite::barrier();
        if (rank == 0) {
            send(own, 0);
            send(result.blocks[1], 0);
            std::cout << "SENT from=p0 to=p1 message=\"Hello Word\" counter=0" << std::endl;
        } else {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
            for (;;) {
                std::uint64_t ready = 0;
                pgaslite::read(own, ready_offset, &ready, sizeof ready);
                if (ready == 1) break;
                if (ready != 0) throw std::runtime_error("invalid mailbox ready flag");
                if (std::chrono::steady_clock::now() >= deadline)
                    throw std::runtime_error("no message within 60 seconds; restart the entire test");
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            validate_message(own);
            std::uint64_t incoming = 0;
            pgaslite::read(own, counter_offset, &incoming, sizeof incoming);
            if (incoming != rank - 1) throw std::runtime_error("received counter is out of sequence");
            if (pgaslite::compare_exchange(own, counter_offset, incoming, incoming + 1) != incoming)
                throw std::runtime_error("counter changed unexpectedly");
            std::cout << "RECEIVED process=p" << rank << " from=p" << rank - 1
                      << " message=\"Hello Word\" received_counter=" << incoming
                      << " counter=" << incoming + 1 << std::endl;
            if (rank + 1 < count) {
                send(result.blocks[rank + 1], incoming + 1);
                std::cout << "SENT from=p" << rank << " to=p" << rank + 1
                          << " message=\"Hello Word\" counter=" << incoming + 1 << std::endl;
            }
        }
        pgaslite::barrier();
        // Verify all six persisted mailbox records from every process.
        for (std::size_t owner = 0; owner < count; ++owner) {
            validate_message(result.blocks[owner]);
            std::uint64_t actual = 0;
            pgaslite::read(result.blocks[owner], counter_offset, &actual, sizeof actual);
            if (actual != owner) throw std::runtime_error("final mailbox counter mismatch");
        }
        for (auto block : result.blocks) pgaslite::release_block(block);
        pgaslite::finalize();
        print_states(std::cout, self);
        for (const auto& entry : pgaslite::state_vector())
            if (entry.status != pgaslite::ProcessStatus::healthy || entry.failed_operations != 0)
                throw std::runtime_error("unexpected peer failure in successful chain");
        std::cout << "PASS rank=" << rank << " final_counter=" << count - 1
                  << " verified_blocks=" << count << std::endl;
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "CHAIN failure: " << error.what() << std::endl;
        print_states(std::cerr, self);
        // No collective finalize on a failed experiment: peers may be gone.
        // Exiting this process tears down its listeners and in-memory data.
        return 1;
    }
}
