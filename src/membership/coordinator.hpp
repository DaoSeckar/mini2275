#pragma once

#include "region.pb.h"
#include <chrono>
#include <mutex>
#include <set>

namespace pgaslite {

// Pure startup state machine. Transport probes occur before admission.
class MembershipCoordinator {
public:
    MembershipCoordinator(std::string run, rpc::Member local, std::size_t count,
                          std::size_t block_size,
                          std::chrono::steady_clock::time_point deadline);
    rpc::MembershipSnapshot snapshot(const std::string& run = {});
    rpc::MembershipSnapshot admit(const rpc::Registration& request);
    rpc::MembershipSnapshot acknowledge(const rpc::MembershipRequest& request, bool ready);
    rpc::MembershipSnapshot abort(const rpc::MembershipRequest& request);
private:
    void check_run(const std::string& run);
    void check_member(const rpc::MembershipRequest& request);
    void expire();
    void freeze();
    std::mutex mutex_;
    rpc::MembershipSnapshot state_;
    std::set<std::string> acknowledged_, ready_;
    std::chrono::steady_clock::time_point deadline_;
};

bool valid_lan_ipv4(const std::string& ip, bool allow_loopback);
std::string roster_digest(const rpc::MembershipSnapshot& snapshot);
}
