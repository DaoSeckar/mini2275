#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace pgaslite {

struct Peer {
    std::string host;
    std::uint16_t port;
};

class Node {
public:
    explicit Node(std::string bind_address = "127.0.0.1",
                  std::uint16_t port = 0);
    ~Node();

    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;
    Node(Node&&) = delete;
    Node& operator=(Node&&) = delete;

    void start();
    void stop();
    std::uint16_t port() const noexcept;

    void create_region(const std::string& id, std::size_t size);
    void put(const Peer& peer, const std::string& region,
             std::uint64_t offset, const std::vector<std::uint8_t>& bytes);
    std::vector<std::uint8_t> get(const Peer& peer, const std::string& region,
                                  std::uint64_t offset, std::size_t size);

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}
