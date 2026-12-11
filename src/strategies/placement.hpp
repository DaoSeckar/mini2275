#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace pgaslite {
  // std::hash differs between standard libraries, and every host must agree on the home.
  inline std::uint64_t fnv1a(const std::string& text) {
    std::uint64_t hash = 14695981039346656037ULL;
    for (const unsigned char c : text) {
      hash ^= c;
      hash *= 1099511628211ULL;
    }
    return hash;
  }

  inline std::size_t default_home(const std::string& name, std::size_t processes) {
    return static_cast<std::size_t>(fnv1a(name) % processes);
  }

  // The home first, then the next replicas - 1 processes, wrapping around.
  inline std::vector<std::size_t> replica_set(std::size_t home, std::size_t processes,
                                              std::size_t replicas) {
    const auto count = std::min(replicas, processes);
    std::vector<std::size_t> set;
    set.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      set.push_back((home + i) % processes);
    }
    return set;
  }
}
