#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace pgaslite {

struct ProcessEndpoint {
    std::string process_id;
    std::string host;
    std::uint16_t port = 0;
};

struct LamportVersion {
    std::uint64_t counter = 0;
    std::string writer_id;

    friend bool operator==(const LamportVersion& left,
                           const LamportVersion& right) {
        return left.counter == right.counter &&
               left.writer_id == right.writer_id;
    }

    friend bool operator!=(const LamportVersion& left,
                           const LamportVersion& right) {
        return !(left == right);
    }

    friend bool operator<(const LamportVersion& left,
                          const LamportVersion& right) {
        return left.counter < right.counter ||
               (left.counter == right.counter &&
                left.writer_id < right.writer_id);
    }

    friend bool operator>(const LamportVersion& left,
                          const LamportVersion& right) {
        return right < left;
    }

    friend bool operator<=(const LamportVersion& left,
                           const LamportVersion& right) {
        return !(right < left);
    }

    friend bool operator>=(const LamportVersion& left,
                           const LamportVersion& right) {
        return !(left < right);
    }
};

enum class ReplicaOperation {
    create,
    release,
    query,
    prepare,
    accept,
    repair
};

enum class TransportStatus {
    ok,
    invalid_request,
    block_not_found,
    version_conflict,
    request_timeout,
    shutting_down,
    transport_error
};

struct ReplicaRequest {
    std::string request_id;
    std::string source_process_id;
    std::string block_id;
    ReplicaOperation operation = ReplicaOperation::query;
    std::uint64_t offset = 0;
    std::uint64_t size = 0;
    std::uint64_t block_size = 0;
    std::vector<std::uint8_t> data;
    LamportVersion version;
    std::optional<LamportVersion> expected_version;
};

struct ReplicaResponse {
    TransportStatus status = TransportStatus::ok;
    std::string message;
    LamportVersion version;
    bool promised = false;
    std::vector<std::uint8_t> data;
};

class PeerTransport {
public:
    PeerTransport(std::string process_id, std::string bind_address,
                  std::uint16_t port, std::string advertised_address = {});
    ~PeerTransport();

    PeerTransport(const PeerTransport&) = delete;
    PeerTransport& operator=(const PeerTransport&) = delete;
    PeerTransport(PeerTransport&&) = delete;
    PeerTransport& operator=(PeerTransport&&) = delete;

    void start_bootstrap();
    void start();
    std::vector<ProcessEndpoint> join(const ProcessEndpoint& bootstrap,
                                      std::chrono::milliseconds timeout);
    void stop();

    ProcessEndpoint endpoint() const;
    std::vector<ProcessEndpoint> members() const;

    ReplicaResponse request(const ProcessEndpoint& peer,
                            const ReplicaRequest& request,
                            std::chrono::milliseconds timeout);

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}