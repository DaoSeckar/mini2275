#include "pgaslite/pgas.hpp"

#include "store/heap_store.hpp"
#include "transport/client.hpp"
#include "transport/server.hpp"

#include <string>
#include <utility>

namespace pgaslite {

class Node::Impl {
public:
    Impl(std::string address, std::uint16_t port)
        : server(store, std::move(address), port) {}

    // Declared before server: the server holds a reference to it.
    HeapStore store;
    Server server;
    Client client;
};

Node::Node(std::string bind_address, std::uint16_t port)
    : impl_(new Impl(std::move(bind_address), port)) {}

Node::~Node() = default;

void Node::start() {
    impl_->server.start();
}

void Node::stop() {
    impl_->server.stop();
}

std::uint16_t Node::port() const noexcept {
    return impl_->server.port();
}

void Node::create_region(const std::string& id, std::size_t size) {
    impl_->store.create_block(id, size);
}

void Node::put(const Peer& peer, const std::string& region,
               std::uint64_t offset,
               const std::vector<std::uint8_t>& bytes) {
    impl_->client.put(peer.host, peer.port, region, offset,
                      std::string(bytes.begin(), bytes.end()));
}

std::vector<std::uint8_t> Node::get(const Peer& peer, const std::string& region,
                                    std::uint64_t offset, std::size_t size) {
    const auto data = impl_->client.get(peer.host, peer.port, region, offset, size);
    return std::vector<std::uint8_t>(data.begin(), data.end());
}

}
