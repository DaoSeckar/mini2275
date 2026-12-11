#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>

namespace pgaslite {
  // Counts arrivals per epoch and releases everyone once all participants arrive.
  // Every participant must use the same sequence of epochs, starting at 1.
  class BarrierCoordinator {
    public:
      BarrierCoordinator(std::size_t participants, std::chrono::milliseconds timeout)
        : participants_(participants), timeout_(timeout) {}

      // Returns false if the epoch was not released within the timeout.
      bool arrive(std::uint64_t epoch) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (epoch <= released_) {
          return true;
        }
        if (++arrivals_[epoch] >= participants_) {
          arrivals_.erase(epoch);
          released_ = epoch;
          released_cv_.notify_all();
          return true;
        }
        if (released_cv_.wait_for(lock, timeout_, [&] { return epoch <= released_; })) {
          return true;
        }
        const auto it = arrivals_.find(epoch);
        if (it != arrivals_.end() && --it->second == 0) {
          arrivals_.erase(it);
        }
        return false;
      }

    private:
      const std::size_t participants_;
      const std::chrono::milliseconds timeout_;
      std::mutex mutex_;
      std::condition_variable released_cv_;
      std::map<std::uint64_t, std::size_t> arrivals_;
      std::uint64_t released_ = 0;
  };
}
