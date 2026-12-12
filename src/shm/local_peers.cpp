#include "shm/local_peers.hpp"

#include "pgaslite/pgaslite.hpp"

namespace pgaslite::shm {

  void LocalPeers::map_peers(std::size_t self, const std::vector<std::string>& node_of,
                             const std::vector<std::string>& segment_names) {
    if (node_of.size() != segment_names.size()) {
      throw Error(ErrorCode::internal, "node_of and segment_names size mismatch");
    }
    if (self >= node_of.size()) {
      throw Error(ErrorCode::internal, "self out of range for LocalPeers");
    }

    segments_.clear();
    segments_.resize(node_of.size());
    const auto& my_node = node_of[self];
    for (std::size_t i = 0; i < node_of.size(); ++i) {
      if (i == self || node_of[i] != my_node) {
        continue;
      }
      segments_[i] = open_peer_segment(segment_names[i]);
    }
  }

}
