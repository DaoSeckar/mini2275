// Mode B failure handling (design 6.7): dead same-host home leaves a frozen mapped
// segment; barrier names the missing process; stale segments are reclaimed on restart.
#include "pgaslite/pgaslite.hpp"
#include "platform/shared_segment.hpp"
#include "shm/local_peers.hpp"
#include "test_support.hpp"

#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using test_support::require;
using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

constexpr std::size_t processes = 3;
constexpr milliseconds rpc_timeout{300};
constexpr milliseconds barrier_timeout{1000};
constexpr milliseconds margin{500};
constexpr std::uint64_t block_size = 64;
constexpr std::uint64_t cas_base = 32;

std::string job_tag(const std::string& tag) {
  // Short: macOS shm names are ≤ 31 characters including the leading '/'.
  return "f" + std::to_string(getpid() % 10000) + tag;
}

void unlink_job(const std::string& job, std::size_t n) {
  for (std::size_t i = 0; i < n; ++i) {
    try {
      pgaslite::platform::SharedSegment::remove(pgaslite::shm::segment_name_for(job, i));
    } catch (const std::exception& error) {
      std::cerr << "cleanup of job " << job << " id " << i << " failed: " << error.what() << '\n';
    }
  }
}

struct JobCleanup {
  std::string job;
  std::size_t n;
  JobCleanup(std::string job_name, std::size_t count) : job(std::move(job_name)), n(count) {
    unlink_job(job, n);
  }
  ~JobCleanup() { unlink_job(job, n); }
};

std::uint64_t value_for(std::size_t writer, std::size_t home) {
  return 0x1000 * (writer + 1) + home;
}

std::string to_ms(Clock::duration elapsed) {
  return std::to_string(std::chrono::duration_cast<milliseconds>(elapsed).count()) + " ms";
}

bool is_failure(pgaslite::ErrorCode code) {
  return code == pgaslite::ErrorCode::unavailable || code == pgaslite::ErrorCode::timeout;
}

template <typename Function>
std::string expect_failure(Function operation, milliseconds bound, const std::string& what) {
  const auto start = Clock::now();
  try {
    operation();
  } catch (const pgaslite::Error& error) {
    const auto elapsed = Clock::now() - start;
    require(is_failure(error.code()), what + ": wrong error: " + error.what());
    require(elapsed < bound, what + " took " + to_ms(elapsed) + ", bound " + to_ms(bound));
    return error.what();
  }
  throw std::runtime_error(what + " succeeded");
}

bool ends_with(const std::string& text, const std::string& suffix) {
  return text.size() >= suffix.size()
         && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

// Victim dies only after every survivor has left the barrier (so process 0 can still
// answer the survivors' Barrier RPCs if it is not the victim).
void wait_for_survivor_acks(pgaslite::BlockHandle acks, std::size_t victim) {
  const auto give_up = Clock::now() + std::chrono::seconds(5);
  for (;;) {
    bool all = true;
    for (std::size_t i = 0; i < processes; ++i) {
      if (i == victim) {
        continue;
      }
      std::uint64_t ack = 0;
      pgaslite::read(acks, 8 * i, &ack, sizeof ack);
      all = all && (ack == 1);
    }
    if (all) {
      return;
    }
    require(Clock::now() < give_up, "survivors did not acknowledge the barrier");
    std::this_thread::sleep_for(milliseconds(10));
  }
}

void wait_for_victim_exit_mark(pgaslite::BlockHandle acks, std::size_t victim) {
  const auto give_up = Clock::now() + std::chrono::seconds(5);
  for (;;) {
    std::uint64_t mark = 0;
    pgaslite::read(acks, 8 * victim, &mark, sizeof mark);
    if (mark == 2) {
      return;
    }
    require(Clock::now() < give_up, "victim did not mark exit");
    std::this_thread::sleep_for(milliseconds(10));
  }
}

void survive_same_host_death(std::size_t victim, std::size_t self,
                             const std::vector<pgaslite::BlockHandle>& blocks,
                             pgaslite::BlockHandle acks) {
  wait_for_victim_exit_mark(acks, victim);

  // Documented Mode B behaviour: the dead home's segment stays mapped; pre-death
  // bytes remain readable and further writes still succeed on the orphaned mapping.
  // Other survivors may already have overwritten their own slots below.
  const auto dead_home = blocks[victim];
  {
    std::uint64_t own = 0;
    pgaslite::read(dead_home, 8 * self, &own, sizeof own);
    require(own == value_for(self, victim), "frozen read of own pre-death slot on dead home");
    std::uint64_t victims = 0;
    pgaslite::read(dead_home, 8 * victim, &victims, sizeof victims);
    require(victims == value_for(victim, victim),
            "frozen read of victim's pre-death slot on dead home");
  }
  const std::uint64_t after = value_for(self, victim) + 200;
  pgaslite::write(dead_home, 8 * self, &after, sizeof after);
  std::uint64_t back = 0;
  pgaslite::read(dead_home, 8 * self, &back, sizeof back);
  require(back == after, "write into frozen same-host segment");
  require(pgaslite::compare_exchange(dead_home, cas_base + 8 * self, 0, 3) == 0,
          "CAS into frozen same-host segment");

  // Blocks homed on survivors stay fully usable (own store or LocalPeers).
  for (std::size_t home = 0; home < processes; ++home) {
    if (home == victim) {
      continue;
    }
    const auto block = blocks[home];
    const auto where = " (block homed on " + std::to_string(home) + ")";
    for (std::size_t writer = 0; writer < processes; ++writer) {
      std::uint64_t value = 0;
      pgaslite::read(block, 8 * writer, &value, sizeof value);
      const bool overwritten = writer != self && writer != victim
                               && value == value_for(writer, home) + 100;
      require(value == value_for(writer, home) || overwritten,
              "slot of process " + std::to_string(writer) + where);
    }
    const std::uint64_t updated = value_for(self, home) + 100;
    pgaslite::write(block, 8 * self, &updated, sizeof updated);
    std::uint64_t got = 0;
    pgaslite::read(block, 8 * self, &got, sizeof got);
    require(got == updated, "write after same-host failure" + where);
    require(pgaslite::compare_exchange(block, cas_base + 8 * self, 0, 7) == 0,
            "CAS after same-host failure" + where);
    require(pgaslite::compare_exchange(block, cas_base + 8 * self, 7, 8) == 7,
            "second CAS" + where);
  }

  const auto barrier_bound = barrier_timeout + rpc_timeout + margin;
  const auto message = expect_failure([] { pgaslite::barrier(); }, barrier_bound,
                                      "barrier without the same-host victim");
  require(ends_with(message, "missing processes: " + std::to_string(victim)),
          "barrier error names the victim: " + message);

  expect_failure([] { pgaslite::finalize(); }, barrier_bound, "finalize without the victim");
  test_support::require_error([] { pgaslite::process_id(); }, pgaslite::ErrorCode::invalid,
                              "finalize released the state");
}

void run_same_host_death(std::size_t self, std::uint16_t base_port, const std::string& job,
                         std::size_t victim) {
  auto config = test_support::config_for(self, processes, base_port);
  config.mode = pgaslite::AccessMode::shared_memory;
  config.job = job;
  config.segment_size = 4u << 20;
  config.rpc_timeout = rpc_timeout;
  config.barrier_timeout = barrier_timeout;
  pgaslite::initialize(config);

  std::vector<pgaslite::BlockHandle> blocks;
  for (std::size_t home = 0; home < processes; ++home) {
    blocks.push_back(pgaslite::register_block("failure" + std::to_string(home), block_size, home));
  }
  // Slot 8*i: survivor ack (=1). Slot 8*victim: exit mark (=2) written just before _exit.
  const auto acks = pgaslite::register_block("acks", 8 * processes, 0);
  for (std::size_t home = 0; home < processes; ++home) {
    const auto value = value_for(self, home);
    pgaslite::write(blocks[home], 8 * self, &value, sizeof value);
  }
  pgaslite::barrier();

  if (self == victim) {
    wait_for_survivor_acks(acks, victim);
    const std::uint64_t exiting = 2;
    pgaslite::write(acks, 8 * victim, &exiting, sizeof exiting);
    _exit(0);
  }

  const std::uint64_t ack = 1;
  pgaslite::write(acks, 8 * self, &ack, sizeof ack);
  survive_same_host_death(victim, self, blocks, acks);
}

void test_same_host_home_dies() {
  constexpr std::size_t victim = 2;
  const auto job = job_tag("d");
  JobCleanup cleanup(job, processes);
  const auto base = test_support::base_port();

  test_support::GroupOptions options;
  options.expendable = {victim};
  options.limit = std::chrono::seconds(30);

  const auto start = Clock::now();
  const bool ok = test_support::run_group(
      processes, "same-host home dies",
      [&](std::size_t self) { run_same_host_death(self, base, job, victim); }, options);
  require(ok, "same-host home dies children succeeded");
  std::cout << "same-host home dies passed (" << to_ms(Clock::now() - start) << ")\n";
}

// Child initializes Mode B and exits without finalize/unlink; the next initialize with
// the same job reclaims the stale segment (create_or_reclaim).
void test_stale_segment_reclaim() {
  const auto job = job_tag("s");
  JobCleanup cleanup(job, 1);
  const auto base = test_support::base_port();
  const auto next_base = static_cast<std::uint16_t>(base + 10);

  const bool crash_ok = test_support::run_group(1, "Mode B crash leave segment", [&](std::size_t self) {
    auto config = test_support::config_for(self, 1, base);
    config.mode = pgaslite::AccessMode::shared_memory;
    config.job = job;
    config.segment_size = 1u << 20;
    pgaslite::initialize(config);
    const auto block = pgaslite::register_block("leftover", 16, 0);
    const std::uint64_t marker = 0xDEADBEEFCAFEull;
    pgaslite::write(block, 0, &marker, sizeof marker);
    // Skip finalize so the segment name stays until the next run reclaims it.
    _exit(0);
  });
  require(crash_ok, "crash child left a stale segment");

  const bool reclaim_ok = test_support::run_group(1, "Mode B reclaim stale", [&](std::size_t self) {
    auto config = test_support::config_for(self, 1, next_base);
    config.mode = pgaslite::AccessMode::shared_memory;
    config.job = job;
    config.segment_size = 1u << 20;
    pgaslite::initialize(config);
    const auto block = pgaslite::register_block("fresh", 16, 0);
    std::uint64_t word = 0x1111;
    pgaslite::write(block, 0, &word, sizeof word);
    std::uint64_t back = 0;
    pgaslite::read(block, 0, &back, sizeof back);
    require(back == word, "reclaimed segment is usable");
    pgaslite::release_block(block);
    pgaslite::finalize();
  });
  require(reclaim_ok, "reclaim after crash succeeded");
  std::cout << "stale segment reclaim passed\n";
}

}

int main() {
  // gRPC must not be initialized in this process before forking.
  const std::vector<std::pair<const char*, void (*)()>> tests{
      {"same-host home dies", test_same_host_home_dies},
      {"stale segment reclaim", test_stale_segment_reclaim},
  };
  try {
    for (const auto& test : tests) {
      std::cout << test.first << '\n';
      test.second();
    }
    std::cout << "All Mode B failure tests passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "Test failure: " << error.what() << '\n';
    return 1;
  }
}
