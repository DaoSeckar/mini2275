#include "membership/coordinator.hpp"
#include "pgaslite/pgaslite.hpp"
#include <sstream>
#include <iomanip>

namespace pgaslite {
namespace {
void invalid(const std::string& message) { throw Error(ErrorCode::invalid, message); }
}

bool valid_lan_ipv4(const std::string& ip, bool allow_loopback) {
    std::istringstream stream(ip);
    std::string part;
    unsigned values[4]{};
    for (int i = 0; i < 4; ++i) {
        if (!std::getline(stream, part, '.') || part.empty() || part.size() > 3 ||
            (part.size() > 1 && part[0] == '0')) return false;
        for (char c : part) {
            if (c < '0' || c > '9') return false;
            values[i] = values[i] * 10 + static_cast<unsigned>(c - '0');
        }
        if (values[i] > 255) return false;
    }
    if (stream.rdbuf()->in_avail() != 0 || ip.back() == '.') return false;
    return values[0] > 0 && values[0] < 224 &&
           (values[0] != 127 || allow_loopback);
}

std::string roster_digest(const rpc::MembershipSnapshot& snapshot) {
    // Length-prefixed fields, fixed numeric rank ordering. This is an accidental
    // mismatch checksum, not authentication or a cryptographic signature.
    std::uint64_t hash = 14695981039346656037ULL;
    auto add = [&](const std::string& field) {
        const auto text = std::to_string(field.size()) + ":" + field;
        for (unsigned char c : text) { hash ^= c; hash *= 1099511628211ULL; }
    };
    add(snapshot.run_id()); add(std::to_string(snapshot.protocol_version()));
    add(std::to_string(snapshot.expected_processes()));
    add(std::to_string(snapshot.block_size()));
    for (const auto& m : snapshot.members()) {
        add(std::to_string(m.rank())); add(m.instance_id()); add(m.host());
        add(std::to_string(m.membership_port())); add(std::to_string(m.data_port()));
    }
    std::ostringstream out;
    out << std::hex << std::setw(16) << std::setfill('0') << hash;
    return out.str();
}

MembershipCoordinator::MembershipCoordinator(std::string run, rpc::Member local,
        std::size_t count, std::size_t block_size,
        std::chrono::steady_clock::time_point deadline) : deadline_(deadline) {
    if (count == 0 || count > 64 ||
        (block_size != 0 && (block_size < 16 || block_size > 64ULL*1024*1024)) )
        invalid("expected processes must be 1..64 and block size must be 0 or 16 bytes..64 MiB");
    state_.set_run_id(std::move(run)); state_.set_protocol_version(1);
    state_.set_expected_processes(static_cast<std::uint32_t>(count));
    state_.set_block_size(block_size); local.set_rank(0);
    *state_.add_members() = std::move(local);
    if (count == 1) freeze();
}

void MembershipCoordinator::expire() {
    if (state_.phase() != rpc::MembershipSnapshot::RUNNING &&
        state_.phase() != rpc::MembershipSnapshot::ABORTED &&
        std::chrono::steady_clock::now() >= deadline_) {
        state_.set_phase(rpc::MembershipSnapshot::ABORTED);
        state_.set_reason("startup deadline exceeded");
    }
}
void MembershipCoordinator::check_run(const std::string& run) {
    if (run != state_.run_id()) invalid("wrong or stale run ID");
    expire();
    if (state_.phase() == rpc::MembershipSnapshot::ABORTED)
        throw Error(ErrorCode::unavailable, state_.reason());
}
void MembershipCoordinator::freeze() {
    state_.set_phase(rpc::MembershipSnapshot::FROZEN);
    state_.set_roster_digest(roster_digest(state_));
}
rpc::MembershipSnapshot MembershipCoordinator::snapshot(const std::string& run) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!run.empty() && run != state_.run_id()) invalid("wrong or stale run ID");
    expire(); return state_;
}
rpc::MembershipSnapshot MembershipCoordinator::admit(const rpc::Registration& request) {
    std::lock_guard<std::mutex> lock(mutex_);
    check_run(request.run_id());
    if (request.protocol_version() != 1) invalid("incompatible protocol version");
    const auto& m = request.member();
    if (m.instance_id().empty() || m.instance_id().size() > 128 ||
        !valid_lan_ipv4(m.host(), true) || !m.membership_port() ||
        m.membership_port() > 65535 || !m.data_port() || m.data_port() > 65535 ||
        m.membership_port() == m.data_port()) invalid("invalid member endpoints or identity");
    for (const auto& current : state_.members()) {
        if (current.instance_id() == m.instance_id()) {
            if (current.host() != m.host() || current.membership_port() != m.membership_port() ||
                current.data_port() != m.data_port()) invalid("instance changed endpoints");
            return state_; // Idempotent even after the roster is frozen.
        }
        if (current.host() == m.host() &&
            (current.membership_port() == m.membership_port() ||
             current.data_port() == m.data_port() ||
             current.membership_port() == m.data_port() ||
             current.data_port() == m.membership_port())) invalid("endpoint already registered");
    }
    if (state_.phase() != rpc::MembershipSnapshot::FORMING) invalid("membership is frozen");
    const auto rank = state_.members_size();
    auto* added = state_.add_members(); *added = m; added->set_rank(rank);
    if (state_.members_size() == static_cast<int>(state_.expected_processes())) freeze();
    return state_;
}
void MembershipCoordinator::check_member(const rpc::MembershipRequest& request) {
    check_run(request.run_id());
    for (const auto& m : state_.members())
        if (m.instance_id() == request.instance_id()) return;
    invalid("unregistered instance");
}
rpc::MembershipSnapshot MembershipCoordinator::acknowledge(
        const rpc::MembershipRequest& request, bool ready) {
    std::lock_guard<std::mutex> lock(mutex_);
    check_member(request);
    if (state_.phase() == rpc::MembershipSnapshot::FORMING ||
        request.roster_digest() != state_.roster_digest()) invalid("roster not frozen or digest mismatch");
    if (ready && state_.phase() == rpc::MembershipSnapshot::FROZEN)
        invalid("data startup not authorized");
    auto& acknowledgements = ready ? ready_ : acknowledged_;
    acknowledgements.insert(request.instance_id());
    if (acknowledgements.size() == state_.expected_processes()) {
        if (ready) state_.set_phase(rpc::MembershipSnapshot::RUNNING);
        else if (state_.phase() == rpc::MembershipSnapshot::FROZEN)
            state_.set_phase(rpc::MembershipSnapshot::START_DATA);
    }
    return state_;
}
rpc::MembershipSnapshot MembershipCoordinator::abort(const rpc::MembershipRequest& request) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_.phase() == rpc::MembershipSnapshot::ABORTED && request.run_id() == state_.run_id())
        return state_;
    check_member(request);
    state_.set_phase(rpc::MembershipSnapshot::ABORTED);
    state_.set_reason(request.reason().substr(0, 512));
    return state_;
}
}
