#pragma once

#include <cstddef>
#include <cstdint>

namespace pgaslite {
  constexpr std::size_t max_block_name = 1024;
  constexpr std::uint64_t max_transfer_size = 64ULL * 1024ULL * 1024ULL;

  // gRPC's default limit is 4 MiB; leave room for the name and protobuf framing.
  constexpr int max_rpc_message_size =
      static_cast<int>(max_transfer_size + max_block_name + 64);
}
