#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace pgaslite {
  // Records which participants have arrived at each epoch and releases everyone once
  // all of them have. Every participant must use the same sequence of epochs, starting at 1.
  class BarrierCoordinator {
    public:
      BarrierCoordinator(std::size_t participants, std::chrono::milliseconds timeout)
        : participants_(participants), timeout_(timeout) {}

      // Returns std::nullopt once the epoch is released. On timeout the arrival is
      // withdrawn and the result lists the participants that never arrived at this
      // epoch; if all of them did, it lists those that have since given up waiting.
      std::optional<std::vector<std::size_t>> arrive(std::uint64_t epoch, std::size_t id) {
        if (id >= participants_) {
          throw std::invalid_argument("barrier participant " + std::to_string(id) + " is out of range");
        }
        std::unique_lock<std::mutex> lock(mutex_);
        if (epoch <= released_) {
          return std::nullopt;
        }
        auto& state = epochs_[epoch];
        state.arrived.insert(id);
        ++state.waiting[id];
        if (state.waiting.size() >= participants_) {
          epochs_.erase(epoch);
          released_ = epoch;
          released_cv_.notify_all();
          return std::nullopt;
        }
        if (released_cv_.wait_for(lock, timeout_, [&] { return epoch <= released_; })) {
          return std::nullopt;
        }

        // Still present: this call's own entry in `waiting` keeps the epoch alive.
        const auto it = epochs_.find(epoch);
        auto& pending = it->second;
        std::vector<std::size_t> missing;
        for (std::size_t i = 0; i < participants_; ++i) {
          if (pending.arrived.count(i) == 0) {
            missing.push_back(i);
          }
        }
        if (missing.empty()) {
          for (std::size_t i = 0; i < participants_; ++i) {
            if (pending.waiting.count(i) == 0) {
              missing.push_back(i);
            }
          }
        }
        const auto own = pending.waiting.find(id);
        if (--own->second == 0) {
          pending.waiting.erase(own);
        }
        if (pending.waiting.empty()) {
          epochs_.erase(it);
        }
        return missing;
      }

    private:
      struct Epoch {
        std::set<std::size_t> arrived;                // everyone who arrived, even if they gave up
        std::map<std::size_t, std::size_t> waiting;   // id -> calls still waiting (duplicates count once)
      };

      const std::size_t participants_;
      const std::chrono::milliseconds timeout_;
      std::mutex mutex_;
      std::condition_variable released_cv_;
      std::map<std::uint64_t, Epoch> epochs_;
      std::uint64_t released_ = 0;
  };

  inline std::string barrier_timeout_message(const std::vector<std::size_t>& missing) {
    std::string message = "barrier timed out; missing processes:";
    for (std::size_t i = 0; i < missing.size(); ++i) {
      message += (i == 0 ? " " : ", ") + std::to_string(missing[i]);
    }
    return message;
  }
}
