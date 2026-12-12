#pragma once

#include "pgaslite/pgaslite.hpp"
#include "platform/shared_segment.hpp"
#include "shm/layout.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace pgaslite::shm {

  // Same-host peer segment maps for Mode B. Empty in Mode A (is_local always false).
  // Own-home blocks go through BlockStore; this only covers other processes on the node.
  //
  // Failure (design 6.7): if a same-host home dies, its segment stays mapped here.
  // Peers can still read/write the orphaned bytes under the block lock; there is no
  // process_alive check on the data path. Detection is via barrier timeout naming the
  // missing process. Stale data is frozen (the home no longer updates it), not rejected.
  class LocalPeers {
    public:
      LocalPeers() = default;

      LocalPeers(const LocalPeers&) = delete;
      LocalPeers& operator=(const LocalPeers&) = delete;

      // Open and check every other same-node peer's segment. segments[i] is null for
      // this process and for processes on other nodes.
      void map_peers(std::size_t self, const std::vector<std::string>& node_of,
                     const std::vector<std::string>& segment_names);

      bool is_local(std::size_t home) const noexcept {
        return home < segments_.size() && segments_[home] != nullptr;
      }

      BlockHeader* header_at(std::size_t home, std::uint64_t data_offset) {
        return block_header_at(base(home), data_offset);
      }

      const BlockHeader* header_at(std::size_t home, std::uint64_t data_offset) const {
        return block_header_at(base(home), data_offset);
      }

      char* data_at(std::size_t home, std::uint64_t data_offset) {
        return block_data_at(base(home), data_offset);
      }

      const char* data_at(std::size_t home, std::uint64_t data_offset) const {
        return block_data_at(base(home), data_offset);
      }

      void clear() { segments_.clear(); }

    private:
      void* base(std::size_t home) const {
        if (!is_local(home)) {
          throw Error(ErrorCode::internal, "home is not a mapped local peer");
        }
        return segments_[home]->data();
      }

      std::vector<std::unique_ptr<platform::SharedSegment>> segments_;
  };

  // "/<job>_<process_id>"; macOS allows 31 characters including the leading '/'.
  inline std::string segment_name_for(const std::string& job, std::size_t process_id) {
    return "/" + job + "_" + std::to_string(process_id);
  }

}
