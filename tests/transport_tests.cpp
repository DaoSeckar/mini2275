#include "pgaslite/transport.hpp"

#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace std::chrono_literals;

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

pgaslite::ReplicaRequest make_request(
    const std::string& id, const std::string& source,
    pgaslite::ReplicaOperation operation, const std::string& block = "shared") {
    pgaslite::ReplicaRequest request;
    request.request_id = id;
    request.source_process_id = source;
    request.block_id = block;
    request.operation = operation;
    return request;
}

void require_status(const pgaslite::ReplicaResponse& response,
                    pgaslite::TransportStatus status,
                    const std::string& message) {
    require(response.status == status, message);
}

void run_tests() {
    pgaslite::PeerTransport bootstrap("0", "127.0.0.1", 0);
    pgaslite::PeerTransport first("1", "127.0.0.1", 0);
    pgaslite::PeerTransport second("2", "127.0.0.1", 0);

    bootstrap.start_bootstrap();
    first.start();
    second.start();

    const auto bootstrap_endpoint = bootstrap.endpoint();
    const auto first_members = first.join(bootstrap_endpoint, 2s);
    require(first_members.size() == 2,
            "first join should discover bootstrap and itself");

    const auto second_members = second.join(bootstrap_endpoint, 2s);
    require(second_members.size() == 3,
            "second join should discover existing peers");
    const auto refreshed_members = first.join(bootstrap_endpoint, 2s);
    require(refreshed_members.size() == 3,
            "rejoining should refresh the membership list");

    const auto first_endpoint = first.endpoint();
    const auto second_endpoint = second.endpoint();
    const auto timeout = 2s;

    auto offline_peer = first_endpoint;
    offline_peer.port = 1;
    auto unavailable_query = make_request(
        "query-offline", "2", pgaslite::ReplicaOperation::query);
    unavailable_query.size = 1;
    const auto unavailable =
        second.request(offline_peer, unavailable_query, 50ms);
    require(unavailable.status == pgaslite::TransportStatus::transport_error ||
                unavailable.status == pgaslite::TransportStatus::request_timeout,
            "unreachable peer should return a transport error or timeout");

    auto create = make_request("create-1", "2",
                               pgaslite::ReplicaOperation::create);
    create.block_size = 16;
    require_status(second.request(first_endpoint, create, timeout),
                   pgaslite::TransportStatus::ok,
                   "replica creation should succeed");

    auto query = make_request("query-1", "2",
                              pgaslite::ReplicaOperation::query);
    query.size = 4;
    auto response = second.request(first_endpoint, query, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "query should succeed after block creation");
    require(response.data == std::vector<std::uint8_t>({0, 0, 0, 0}),
            "new block bytes should be zero-initialized");
    require(response.version == pgaslite::LamportVersion{},
            "new block should start at the zero Lamport version");

    auto prepare = make_request("prepare-1", "2",
                                pgaslite::ReplicaOperation::prepare);
    prepare.version = {1, "2"};
    prepare.expected_version = pgaslite::LamportVersion{};
    response = second.request(first_endpoint, prepare, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "prepare should promise a newer version");
    require(response.promised, "successful prepare should report its promise");

    auto accept = make_request("accept-1", "2",
                               pgaslite::ReplicaOperation::accept);
    accept.version = prepare.version;
    accept.offset = 4;
    accept.data = {0x10, 0x20, 0x30, 0x40};
    response = second.request(first_endpoint, accept, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "accept should commit data for the promised version");

    response = second.request(first_endpoint, accept, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "replaying the same request should return its cached result");

    auto conflicting_retry = accept;
    conflicting_retry.data = {0x10, 0x20, 0x30, 0x41};
    response = second.request(first_endpoint, conflicting_retry, timeout);
    require_status(response, pgaslite::TransportStatus::invalid_request,
                   "reusing a request id with different contents must fail");

    query.request_id = "query-2";
    query.offset = 4;
    response = second.request(first_endpoint, query, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "query should read the committed range");
    require(response.data == accept.data && response.version == accept.version,
            "query should return committed bytes and their Lamport version");

    auto stale_prepare = make_request("prepare-stale", "2",
                                      pgaslite::ReplicaOperation::prepare);
    stale_prepare.version = {1, "2"};
    stale_prepare.expected_version = accept.version;
    response = second.request(first_endpoint, stale_prepare, timeout);
    require_status(response, pgaslite::TransportStatus::version_conflict,
                   "replica must reject a Lamport version it has already committed");

    auto wrong_expected = make_request("prepare-conflict", "2",
                                       pgaslite::ReplicaOperation::prepare);
    wrong_expected.version = {2, "2"};
    wrong_expected.expected_version = pgaslite::LamportVersion{};
    response = second.request(first_endpoint, wrong_expected, timeout);
    require_status(response, pgaslite::TransportStatus::version_conflict,
                   "prepare must reject a mismatched expected version");

    auto missing = make_request("query-missing", "2",
                                pgaslite::ReplicaOperation::query, "absent");
    missing.size = 1;
    response = second.request(first_endpoint, missing, timeout);
    require_status(response, pgaslite::TransportStatus::block_not_found,
                   "unknown block should return a typed not-found response");

    auto invalid_range = query;
    invalid_range.request_id = "query-out-of-range";
    invalid_range.offset = 15;
    invalid_range.size = 2;
    response = second.request(first_endpoint, invalid_range, timeout);
    require_status(response, pgaslite::TransportStatus::invalid_request,
                   "out-of-bounds query should return invalid-request");

    auto create_second = make_request("create-second", "1",
                                      pgaslite::ReplicaOperation::create);
    create_second.block_id = "repair-target";
    create_second.block_size = 4;
    require_status(first.request(second_endpoint, create_second, timeout),
                   pgaslite::TransportStatus::ok,
                   "second replica creation should succeed");

    auto repair = make_request("repair-1", "2",
                               pgaslite::ReplicaOperation::repair,
                               "repair-target");
    repair.version = {7, "2"};
    repair.data = {9, 8, 7, 6};
    response = second.request(second_endpoint, repair, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "read-repair update should install a newer full snapshot");

    auto repaired_query = make_request("query-repaired", "1",
                                       pgaslite::ReplicaOperation::query,
                                       "repair-target");
    repaired_query.size = 4;
    response = first.request(second_endpoint, repaired_query, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "repaired replica should serve a query");
    require(response.version == repair.version &&
                response.data == repair.data,
            "repair should update replica bytes and version together");

    auto release = make_request("release-1", "2",
                                pgaslite::ReplicaOperation::release,
                                "repair-target");
    response = second.request(second_endpoint, release, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "release should remove the local replica block");
    repaired_query.request_id = "query-after-release";
    response = first.request(second_endpoint, repaired_query, timeout);
    require_status(response, pgaslite::TransportStatus::block_not_found,
                   "released block should no longer be queryable");

    auto recreate = create_second;
    recreate.request_id = "recreate-second";
    response = first.request(second_endpoint, recreate, timeout);
    require_status(response, pgaslite::TransportStatus::ok,
                   "released block id should be reusable");

    first.stop();
    auto after_stop = repaired_query;
    after_stop.source_process_id = "2";
    response = second.request(first_endpoint, after_stop, 200ms);
    require(response.status == pgaslite::TransportStatus::transport_error ||
                response.status == pgaslite::TransportStatus::request_timeout,
            "request to a stopped peer should report transport failure or timeout");

    second.stop();
    bootstrap.stop();
}

}

int main() {
    try {
        run_tests();
        std::cout << "All peer transport tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Transport test failure: " << error.what() << '\n';
        return 1;
    }
}
