#include "strategies/replicator.hpp"

#include "common/limits.hpp"
#include "pgaslite/pgaslite.hpp"
#include "shm/block_lock.hpp"
#include "shm/local_peers.hpp"
#include "store/block_store.hpp"
#include "strategies/placement.hpp"
#include "transport/client.hpp"

#include <algorithm>
#include <cstring>
#include <string>
#include <utility>

namespace pgaslite {
  namespace {
    // One copy on the home; same-host peers memcpy under the block lock; others RPC.
    class Baseline : public Replicator {
      public:
        Baseline(BlockStore& store, Client& client, shm::LocalPeers& local_peers,
                 std::vector<PeerAddress> peers, std::size_t self)
          : store_(store), client_(client), local_peers_(local_peers), peers_(std::move(peers)),
            self_(self) {}

        std::vector<std::size_t> replicas(std::size_t home) const override {
          return replica_set(home, peers_.size(), 1);
        }

        void write(const Block& block, std::uint64_t offset, const void* src, std::size_t n) override {
          const auto* in = static_cast<const char*>(src);
          for (std::size_t done = 0; done < n;) {
            const auto len = chunk_length(n - done);
            if (block.home == self_) {
              store_.write(block.name, offset + done, std::string(in + done, len));
            } else if (local_peers_.is_local(block.home)) {
              local_write(block, offset + done, in + done, len);
            } else {
              const auto& peer = peers_[block.home];
              client_.put(peer.host, peer.port, block.name, offset + done,
                          std::string(in + done, len));
            }
            done += len;
          }
        }

        void read(const Block& block, std::uint64_t offset, void* dst, std::size_t n) override {
          auto* out = static_cast<char*>(dst);
          for (std::size_t done = 0; done < n;) {
            const auto len = chunk_length(n - done);
            if (block.home == self_) {
              std::string chunk;
              store_.read(block.name, offset + done, len, &chunk);
              if (chunk.size() != len) {
                throw Error(ErrorCode::internal, "short read from block '" + block.name + "'");
              }
              std::memcpy(out + done, chunk.data(), len);
            } else if (local_peers_.is_local(block.home)) {
              local_read(block, offset + done, out + done, len);
            } else {
              const auto& peer = peers_[block.home];
              const auto chunk = client_.get(peer.host, peer.port, block.name, offset + done, len);
              if (chunk.size() != len) {
                throw Error(ErrorCode::internal, "short read from block '" + block.name + "'");
              }
              std::memcpy(out + done, chunk.data(), len);
            }
            done += len;
          }
        }

        std::uint64_t compare_exchange(const Block& block, std::uint64_t offset,
                                       std::uint64_t expected, std::uint64_t desired) override {
          if (block.home == self_) {
            return store_.compare_exchange(block.name, offset, expected, desired);
          }
          if (local_peers_.is_local(block.home)) {
            return local_compare_exchange(block, offset, expected, desired);
          }
          const auto& peer = peers_[block.home];
          return client_.compare_exchange(peer.host, peer.port, block.name, offset, expected, desired);
        }

      private:
        static std::size_t chunk_length(std::size_t remaining) {
          return static_cast<std::size_t>(std::min<std::uint64_t>(remaining, max_transfer_size));
        }

        void check_local_header(const Block& block, shm::BlockHeader& header) const {
          if (header.live.load(std::memory_order_acquire) != 1) {
            throw Error(ErrorCode::not_found, "block '" + block.name + "' is not live");
          }
          if (header.size != block.size || header.name_hash != fnv1a(block.name)) {
            throw Error(ErrorCode::internal, "block header does not match '" + block.name + "'");
          }
        }

        // Same-host memcpy under the block lock. No owner-liveness check: a dead
        // home leaves its segment mapped, so these still succeed on frozen bytes
        // (barrier reports the missing process). Keeps the happy path a plain memcpy.
        void local_write(const Block& block, std::uint64_t offset, const char* src, std::size_t n) {
          auto* header = local_peers_.header_at(block.home, block.data_offset);
          shm::BlockLockGuard guard(*header);
          check_local_header(block, *header);
          if (offset > header->size || n > header->size - offset) {
            throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
          }
          std::memcpy(local_peers_.data_at(block.home, block.data_offset)
                        + static_cast<std::ptrdiff_t>(offset),
                      src, n);
        }

        void local_read(const Block& block, std::uint64_t offset, char* dst, std::size_t n) {
          auto* header = local_peers_.header_at(block.home, block.data_offset);
          shm::BlockLockGuard guard(*header);
          check_local_header(block, *header);
          if (offset > header->size || n > header->size - offset) {
            throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
          }
          std::memcpy(dst,
                      local_peers_.data_at(block.home, block.data_offset)
                        + static_cast<std::ptrdiff_t>(offset),
                      n);
        }

        std::uint64_t local_compare_exchange(const Block& block, std::uint64_t offset,
                                             std::uint64_t expected, std::uint64_t desired) {
          auto* header = local_peers_.header_at(block.home, block.data_offset);
          shm::BlockLockGuard guard(*header);
          check_local_header(block, *header);
          if (offset > header->size || sizeof(std::uint64_t) > header->size - offset) {
            throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
          }
          char* word = local_peers_.data_at(block.home, block.data_offset)
                       + static_cast<std::ptrdiff_t>(offset);
          std::uint64_t previous = 0;
          std::memcpy(&previous, word, sizeof previous);
          if (previous == expected) {
            std::memcpy(word, &desired, sizeof desired);
          }
          return previous;
        }

        BlockStore& store_;
        Client& client_;
        shm::LocalPeers& local_peers_;
        const std::vector<PeerAddress> peers_;
        const std::size_t self_;
    };
  }

  std::unique_ptr<Replicator> make_baseline(BlockStore& store, Client& client,
                                            shm::LocalPeers& local_peers,
                                            std::vector<PeerAddress> peers, std::size_t self) {
    return std::make_unique<Baseline>(store, client, local_peers, std::move(peers), self);
  }
}
