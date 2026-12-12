#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace pgaslite {
  class BlockStore;
  class Client;

  namespace shm {
    class LocalPeers;
  }

  struct PeerAddress {
    std::string host;
    std::uint16_t port;
  };

  struct Block {
    std::string name;
    std::size_t size;
    std::size_t home;
    // Offset of the block's data in its home's shared segment (Mode B). Unused in Mode A.
    std::uint64_t data_offset = 0;
  };

  // Implementations must be thread-safe. Callers check the range and pass n > 0
  // and a non-null buffer. Failures throw StoreError, TransportError or Error.
  class Replicator {
    public:
      virtual ~Replicator() = default;
      // Processes that store a copy of a block homed on `home`; the home comes first.
      virtual std::vector<std::size_t> replicas(std::size_t home) const = 0;
      virtual void write(const Block& block, std::uint64_t offset, const void* src, std::size_t n) = 0;
      virtual void read(const Block& block, std::uint64_t offset, void* dst, std::size_t n) = 0;
      // Callers check that the offset is 8-byte aligned and the word is in range.
      virtual std::uint64_t compare_exchange(const Block& block, std::uint64_t offset,
                                             std::uint64_t expected, std::uint64_t desired) = 0;
  };

  // The store, local peers, client and peers' servers must outlive the replicator.
  // Mode A passes an empty LocalPeers (is_local always false) and a null own_segment.
  // Mode B passes this process's segment base so own-home ops use data_offset (no name map).
  std::unique_ptr<Replicator> make_baseline(BlockStore& store, Client& client,
                                            shm::LocalPeers& local_peers,
                                            std::vector<PeerAddress> peers, std::size_t self,
                                            void* own_segment = nullptr);
}
