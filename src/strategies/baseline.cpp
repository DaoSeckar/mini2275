#include "strategies/replicator.hpp"

#include "common/limits.hpp"
#include "pgaslite/pgaslite.hpp"
#include "store/block_store.hpp"
#include "strategies/placement.hpp"
#include "transport/client.hpp"

#include <algorithm>
#include <cstring>
#include <string>
#include <utility>

namespace pgaslite {
  namespace {
    // One copy on the home; other processes reach it with one RPC per chunk.
    class Baseline : public Replicator {
      public:
        Baseline(BlockStore& store, Client& client, std::vector<PeerAddress> peers, std::size_t self)
          : store_(store), client_(client), peers_(std::move(peers)), self_(self) {}

        std::vector<std::size_t> replicas(std::size_t home) const override {
          return replica_set(home, peers_.size(), 1);
        }

        void write(const Block& block, std::uint64_t offset, const void* src, std::size_t n) override {
          const auto* in = static_cast<const char*>(src);
          const auto& peer = peers_[block.home];
          for (std::size_t done = 0; done < n;) {
            const auto len = chunk_length(n - done);
            const std::string chunk(in + done, len);
            if (block.home == self_) {
              store_.write(block.name, offset + done, chunk);
            } else {
              client_.put(peer.host, peer.port, block.name, offset + done, chunk);
            }
            done += len;
          }
        }

        void read(const Block& block, std::uint64_t offset, void* dst, std::size_t n) override {
          auto* out = static_cast<char*>(dst);
          const auto& peer = peers_[block.home];
          std::string chunk;
          for (std::size_t done = 0; done < n;) {
            const auto len = chunk_length(n - done);
            if (block.home == self_) {
              store_.read(block.name, offset + done, len, &chunk);
            } else {
              chunk = client_.get(peer.host, peer.port, block.name, offset + done, len);
            }
            if (chunk.size() != len) {
              throw Error(ErrorCode::internal, "short read from block '" + block.name + "'");
            }
            std::memcpy(out + done, chunk.data(), len);
            done += len;
          }
        }

        std::uint64_t compare_exchange(const Block& block, std::uint64_t offset,
                                       std::uint64_t expected, std::uint64_t desired) override {
          if (block.home == self_) {
            return store_.compare_exchange(block.name, offset, expected, desired);
          }
          const auto& peer = peers_[block.home];
          return client_.compare_exchange(peer.host, peer.port, block.name, offset, expected, desired);
        }

      private:
        static std::size_t chunk_length(std::size_t remaining) {
          return static_cast<std::size_t>(std::min<std::uint64_t>(remaining, max_transfer_size));
        }

        BlockStore& store_;
        Client& client_;
        const std::vector<PeerAddress> peers_;
        const std::size_t self_;
    };
  }

  std::unique_ptr<Replicator> make_baseline(BlockStore& store, Client& client,
                                            std::vector<PeerAddress> peers, std::size_t self) {
    return std::make_unique<Baseline>(store, client, std::move(peers), self);
  }
}
