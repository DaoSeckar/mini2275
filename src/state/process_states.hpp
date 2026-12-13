#pragma once

#include "pgaslite/process_state.hpp"
#include <mutex>
#include <utility>

namespace pgaslite {

// One table per initialized runtime, shared with the last-snapshot holder so
// callers can inspect observations even after failure cleanup destroys State.
class ProcessStates {
public:
    ProcessStates(const std::vector<std::string>& peers, std::size_t self) {
        for (std::size_t i = 0; i < peers.size(); ++i) {
            ProcessState entry;
            entry.rank = i;
            entry.endpoint = peers[i];
            if (i == self) entry.status = ProcessStatus::healthy;
            entries_.push_back(std::move(entry));
        }
    }

    void observe(std::size_t rank, ProcessFailure failure = ProcessFailure::none) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& entry = entries_.at(rank);
        if (failure == ProcessFailure::none) {
            ++entry.successful_operations;
            if (entry.status != ProcessStatus::corrupt) entry.status = ProcessStatus::healthy;
        } else {
            ++entry.failed_operations;
            entry.status = ProcessStatus::corrupt;
            entry.last_failure = failure;
        }
    }

    StateVector snapshot() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return entries_;
    }

private:
    mutable std::mutex mutex_;
    StateVector entries_;
};

}
