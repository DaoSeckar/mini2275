#include "pgaslite/transport.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace std::chrono_literals;

std::uint16_t parse_port(const char* value) {
    const auto parsed = std::stoul(value);
    if (parsed == 0 || parsed > 65535) {
        throw std::invalid_argument("port must be between 1 and 65535");
    }
    return static_cast<std::uint16_t>(parsed);
}

std::string status_name(pgaslite::TransportStatus status) {
    switch (status) {
        case pgaslite::TransportStatus::ok:
            return "OK";
        case pgaslite::TransportStatus::invalid_request:
            return "INVALID_REQUEST";
        case pgaslite::TransportStatus::block_not_found:
            return "BLOCK_NOT_FOUND";
        case pgaslite::TransportStatus::version_conflict:
            return "VERSION_CONFLICT";
        case pgaslite::TransportStatus::request_timeout:
            return "REQUEST_TIMEOUT";
        case pgaslite::TransportStatus::shutting_down:
            return "SHUTTING_DOWN";
        case pgaslite::TransportStatus::transport_error:
            return "TRANSPORT_ERROR";
    }
    return "UNKNOWN";
}

void require_ok(const pgaslite::ReplicaResponse& response,
                const std::string& operation) {
    if (response.status != pgaslite::TransportStatus::ok) {
        throw std::runtime_error(operation + " returned " +
                                 status_name(response.status) + ": " +
                                 response.message);
    }
}

pgaslite::ReplicaRequest make_request(const std::string& request_id,
                                      const std::string& process_id,
                                      const std::string& block_id,
                                      pgaslite::ReplicaOperation operation) {
    pgaslite::ReplicaRequest request;
    request.request_id = request_id;
    request.source_process_id = process_id;
    request.block_id = block_id;
    request.operation = operation;
    return request;
}

void run_bootstrap(const std::string& bind_address,
                   const std::string& advertised_address,
                   std::uint16_t port) {
    pgaslite::PeerTransport bootstrap("0", bind_address, port,
                                      advertised_address);
    bootstrap.start_bootstrap();

    const auto endpoint = bootstrap.endpoint();
    std::cout << "Bootstrap process 0 listening at " << endpoint.host << ':'
              << endpoint.port << ". Press Enter to stop." << std::endl;
    std::string line;
    std::getline(std::cin, line);
    bootstrap.stop();
}

void run_peer(const std::string& process_id,
              const std::string& bind_address,
              const std::string& advertised_address,
              std::uint16_t port, const std::string& bootstrap_host,
              std::uint16_t bootstrap_port, const std::string& block_id) {
    if (process_id == "0") {
        throw std::invalid_argument("peer process id must not be 0");
    }

    pgaslite::PeerTransport peer(process_id, bind_address, port,
                                 advertised_address);
    peer.start();

    const pgaslite::ProcessEndpoint bootstrap_endpoint{
        "0", bootstrap_host, bootstrap_port};
    const auto members = peer.join(bootstrap_endpoint, 5s);

    const auto bootstrap_member = std::find_if(
        members.begin(), members.end(),
        [](const pgaslite::ProcessEndpoint& member) {
            return member.process_id == "0";
        });
    if (bootstrap_member == members.end()) {
        throw std::runtime_error("bootstrap did not return process 0");
    }

    auto local_replica = peer.endpoint();
    local_replica.host = "127.0.0.1";

    const std::vector<pgaslite::ProcessEndpoint> replicas{
        *bootstrap_member, local_replica};
    const auto timeout = 5s;
    constexpr std::uint64_t block_size = 64;

    std::cout << "Joined membership:\n";
    for (const auto& member : members) {
        std::cout << "  process " << member.process_id << " at " << member.host
                  << ':' << member.port << '\n';
    }

    for (const auto& replica : replicas) {
        auto create = make_request("create-" + replica.process_id, process_id,
                                   block_id, pgaslite::ReplicaOperation::create);
        create.block_size = block_size;
        require_ok(peer.request(replica, create, timeout),
                   "create on process " + replica.process_id);
    }
    std::cout << "Created block '" << block_id << "' on both replicas.\n";

    const pgaslite::LamportVersion version{1, process_id};
    for (const auto& replica : replicas) {
        auto prepare = make_request(
            "prepare-" + replica.process_id, process_id, block_id,
            pgaslite::ReplicaOperation::prepare);
        prepare.version = version;
        prepare.expected_version = pgaslite::LamportVersion{};
        require_ok(peer.request(replica, prepare, timeout),
                   "prepare on process " + replica.process_id);
    }

    const std::vector<std::uint8_t> value{0x10, 0x20, 0x30, 0x40};
    for (const auto& replica : replicas) {
        auto accept = make_request(
            "accept-" + replica.process_id, process_id, block_id,
            pgaslite::ReplicaOperation::accept);
        accept.version = version;
        accept.offset = 8;
        accept.data = value;
        require_ok(peer.request(replica, accept, timeout),
                   "accept on process " + replica.process_id);
    }
    std::cout << "Prepared and accepted version (" << version.counter << ", "
              << version.writer_id << ") on both replicas.\n";

    for (const auto& replica : replicas) {
        auto query = make_request(
            "query-" + replica.process_id, process_id, block_id,
            pgaslite::ReplicaOperation::query);
        query.offset = 8;
        query.size = value.size();
        const auto result = peer.request(replica, query, timeout);
        require_ok(result, "query on process " + replica.process_id);
        if (result.version != version || result.data != value) {
            throw std::runtime_error(
                "replica " + replica.process_id +
                " returned a mismatched version or byte sequence");
        }

        std::cout << "Process " << replica.process_id << " returned:";
        for (const auto byte : result.data) {
            std::cout << " 0x" << std::hex << std::setw(2) << std::setfill('0')
                      << static_cast<unsigned int>(byte);
        }
        std::cout << std::dec << " at version (" << result.version.counter
                  << ", " << result.version.writer_id << ")\n";
    }

    std::cout << "PASS: both replicas have matching data and version."
              << '\n';
    peer.stop();
}

void print_usage() {
    std::cerr
        << "Usage:\n"
        << "  pgaslite_peer_demo bootstrap <bind-ip> <advertise-ip> <port>\n"
        << "  pgaslite_peer_demo peer <process-id> <bind-ip> <advertise-ip> "
           "<port> <bootstrap-ip> <bootstrap-port> <block-id>\n";
}

}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc == 5 && std::string(argv[1]) == "bootstrap") {
            run_bootstrap(argv[2], argv[3], parse_port(argv[4]));
            return 0;
        }
        if (argc == 9 && std::string(argv[1]) == "peer") {
            run_peer(argv[2], argv[3], argv[4], parse_port(argv[5]), argv[6],
                     parse_port(argv[7]), argv[8]);
            return 0;
        }
        print_usage();
        return 2;
    } catch (const std::exception& error) {
        std::cerr << "Peer demo error: " << error.what() << '\n';
        return 1;
    }
}
