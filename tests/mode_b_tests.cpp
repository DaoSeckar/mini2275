// Mode B wiring: same-host accesses make 0 data RPCs; Config::nodes splits hosts.
#include "pgaslite/pgaslite.hpp"
#include "test_support.hpp"

#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

namespace pgaslite {
  // Defined in pgaslite.cpp for Mode B RPC accounting checks.
  std::uint64_t debug_data_rpc_count();
  void debug_reset_data_rpc_count();
}

namespace {

using test_support::require;

std::string job_tag(const std::string& tag) {
  return "m" + std::to_string(getpid() % 10000) + tag;
}

void test_same_host_zero_rpcs() {
  constexpr std::size_t processes = 2;
  const auto base = test_support::base_port();
  const auto job = job_tag("z");

  const bool ok = test_support::run_group(processes, "same-host zero RPCs", [&](std::size_t self) {
    auto config = test_support::config_for(self, processes, base);
    config.mode = pgaslite::AccessMode::shared_memory;
    config.job = job;
    config.segment_size = 4u << 20;
    // Both processes on one node (default from peers' hosts).
    pgaslite::initialize(config);

    const auto block = pgaslite::register_block("shared", 64, 0);
    pgaslite::debug_reset_data_rpc_count();

    std::uint64_t value = 0x1111ULL * (self + 1);
    pgaslite::write(block, 8 * self, &value, sizeof value);
    pgaslite::quiet();
    pgaslite::barrier();

    std::uint64_t other = 0;
    const std::size_t peer_slot = 1 - self;
    pgaslite::read(block, 8 * peer_slot, &other, sizeof other);
    require(other == 0x1111ULL * (peer_slot + 1), "same-host read saw peer write");

    // CAS on the home from both processes (peer uses LocalPeers memcpy).
    (void)pgaslite::compare_exchange(block, 0, 0, static_cast<std::uint64_t>(self + 1));

    require(pgaslite::debug_data_rpc_count() == 0,
            "same-host write/read/CAS must not use Put/Get/CAS RPCs (got "
                + std::to_string(pgaslite::debug_data_rpc_count()) + ")");

    pgaslite::release_block(block);
    pgaslite::finalize();
  });
  require(ok, "same-host zero-RPC children succeeded");
}

void test_split_nodes_use_rpc() {
  // Pretend two hosts via Config::nodes so same loopback peers are remote.
  constexpr std::size_t processes = 2;
  const auto base = test_support::base_port();
  const auto job = job_tag("r");

  const bool ok = test_support::run_group(processes, "split nodes use RPC", [&](std::size_t self) {
    auto config = test_support::config_for(self, processes, base);
    config.mode = pgaslite::AccessMode::shared_memory;
    config.job = job;
    config.segment_size = 4u << 20;
    config.nodes = {"hostA", "hostB"};
    pgaslite::initialize(config);

    const auto block = pgaslite::register_block("remote", 16, 0);
    pgaslite::debug_reset_data_rpc_count();

    if (self == 1) {
      const std::uint64_t value = 99;
      pgaslite::write(block, 0, &value, sizeof value);
      std::uint64_t back = 0;
      pgaslite::read(block, 0, &back, sizeof back);
      require(back == 99, "cross-node write/read");
      require(pgaslite::debug_data_rpc_count() >= 2,
              "cross-node access should use data RPCs");
    }
    pgaslite::barrier();
    pgaslite::release_block(block);
    pgaslite::finalize();
  });
  require(ok, "split-nodes children succeeded");
}

void test_segment_full() {
  constexpr std::size_t processes = 1;
  const auto base = test_support::base_port();
  const auto job = job_tag("f");

  const bool ok = test_support::run_group(processes, "segment full", [&](std::size_t self) {
    auto config = test_support::config_for(self, processes, base);
    config.mode = pgaslite::AccessMode::shared_memory;
    config.job = job;
    config.segment_size = 4096; // one page; only a few small blocks fit
    pgaslite::initialize(config);

    // Keep allocating until the home's segment cannot fit another block.
    bool saw_full = false;
    for (int i = 0; i < 64; ++i) {
      try {
        pgaslite::register_block("blk" + std::to_string(i), 512, 0);
      } catch (const pgaslite::Error& error) {
        require(error.code() == pgaslite::ErrorCode::invalid, "segment full is invalid");
        saw_full = true;
        break;
      }
    }
    require(saw_full, "register_block reports segment full");
    pgaslite::finalize();
  });
  require(ok, "segment-full child succeeded");
}

}

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests{
      {"same-host zero RPCs", test_same_host_zero_rpcs},
      {"split nodes use RPC", test_split_nodes_use_rpc},
      {"segment full", test_segment_full},
  };
  try {
    for (const auto& test : tests) {
      std::cout << test.first << '\n';
      test.second();
    }
    std::cout << "All Mode B tests passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "Test failure: " << error.what() << '\n';
    return 1;
  }
}
