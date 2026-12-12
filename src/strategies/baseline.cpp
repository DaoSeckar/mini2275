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
    // Mode B own-home uses the segment base + Block::data_offset (same as peers), not the
    // BlockStore name map / std::string copies. Mode A and the gRPC server still use store_.
    class Baseline : public Replicator {
      public:
        Baseline(BlockStore& store, Client& client, shm::LocalPeers& local_peers,
                 std::vector<PeerAddress> peers, std::size_t self, void* own_segment)
          : store_(store), client_(client), local_peers_(local_peers), peers_(std::move(peers)),
            self_(self), own_segment_(own_segment) {}

        std::vector<std::size_t> replicas(std::size_t home) const override {
          return replica_set(home, peers_.size(), 1);
        }

        void write(const Block& block, std::uint64_t offset, const void* src, std::size_t n) override {
          const auto* in = static_cast<const char*>(src);
          for (std::size_t done = 0; done < n;) {
            const auto len = chunk_length(n - done);
            if (block.home == self_) {
              if (own_segment_ != nullptr) {
                segment_write(own_segment_, block, offset + done, in + done, len);
              } else {
                store_.write(block.name, offset + done, std::string(in + done, len));
              }
            } else if (local_peers_.is_local(block.home)) {
              segment_write(peer_base(block), block, offset + done, in + done, len);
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
              if (own_segment_ != nullptr) {
                segment_read(own_segment_, block, offset + done, out + done, len);
              } else {
                std::string chunk;
                store_.read(block.name, offset + done, len, &chunk);
                if (chunk.size() != len) {
                  throw Error(ErrorCode::internal, "short read from block '" + block.name + "'");
                }
                std::memcpy(out + done, chunk.data(), len);
              }
            } else if (local_peers_.is_local(block.home)) {
              segment_read(peer_base(block), block, offset + done, out + done, len);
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
            if (own_segment_ != nullptr) {
              return segment_compare_exchange(own_segment_, block, offset, expected, desired);
            }
            return store_.compare_exchange(block.name, offset, expected, desired);
          }
          if (local_peers_.is_local(block.home)) {
            return segment_compare_exchange(peer_base(block), block, offset, expected, desired);
          }
          const auto& peer = peers_[block.home];
          return client_.compare_exchange(peer.host, peer.port, block.name, offset, expected, desired);
        }

      private:
        static std::size_t chunk_length(std::size_t remaining) {
          return static_cast<std::size_t>(std::min<std::uint64_t>(remaining, max_transfer_size));
        }

        void* peer_base(const Block& block) const {
          return local_peers_.data_at(block.home, block.data_offset)
                 - static_cast<std::ptrdiff_t>(block.data_offset);
        }

        void check_segment_header(const Block& block, shm::BlockHeader& header) const {
          if (header.live.load(std::memory_order_acquire) != 1) {
            throw Error(ErrorCode::not_found, "block '" + block.name + "' is not live");
          }
          if (header.size != block.size || header.name_hash != fnv1a(block.name)) {
            throw Error(ErrorCode::internal, "block header does not match '" + block.name + "'");
          }
        }

        // Mode B own-home and same-host: lock + memcpy at data_offset. No name-map lookup.
        // No owner-liveness check on the peer path (frozen segment after death; design 6.7).
        void segment_write(void* base, const Block& block, std::uint64_t offset, const char* src,
                           std::size_t n) {
          auto* header = shm::block_header_at(base, block.data_offset);
          shm::BlockLockGuard guard(*header);
          check_segment_header(block, *header);
          if (offset > header->size || n > header->size - offset) {
            throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
          }
          std::memcpy(shm::block_data_at(base, block.data_offset) + static_cast<std::ptrdiff_t>(offset),
                      src, n);
        }

        void segment_read(void* base, const Block& block, std::uint64_t offset, char* dst,
                          std::size_t n) {
          auto* header = shm::block_header_at(base, block.data_offset);
          shm::BlockLockGuard guard(*header);
          check_segment_header(block, *header);
          if (offset > header->size || n > header->size - offset) {
            throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
          }
          std::memcpy(dst,
                      shm::block_data_at(base, block.data_offset) + static_cast<std::ptrdiff_t>(offset),
                      n);
        }

        std::uint64_t segment_compare_exchange(void* base, const Block& block, std::uint64_t offset,
                                               std::uint64_t expected, std::uint64_t desired) {
          auto* header = shm::block_header_at(base, block.data_offset);
          shm::BlockLockGuard guard(*header);
          check_segment_header(block, *header);
          if (offset > header->size || sizeof(std::uint64_t) > header->size - offset) {
            throw StoreError(StoreErrc::out_of_range, "transfer is outside the block bounds");
          }
          char* word = shm::block_data_at(base, block.data_offset) + static_cast<std::ptrdiff_t>(offset);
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
        void* own_segment_;
    };
  }

  std::unique_ptr<Replicator> make_baseline(BlockStore& store, Client& client,
                                            shm::LocalPeers& local_peers,
                                            std::vector<PeerAddress> peers, std::size_t self,
                                            void* own_segment) {
    return std::make_unique<Baseline>(store, client, local_peers, std::move(peers), self, own_segment);
  }
}
