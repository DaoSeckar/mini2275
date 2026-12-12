#include "membership/coordinator.hpp"
#include "pgaslite/pgaslite.hpp"
#include <iostream>
#include <thread>
#include <vector>
#include <stdexcept>

namespace {
using namespace pgaslite;
using Snapshot = rpc::MembershipSnapshot;
void require(bool value, const char* message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejected(F operation) {
    try { operation(); } catch (const Error&) { return; }
    throw std::runtime_error("expected rejection");
}
rpc::Member member(unsigned i) {
    rpc::Member m;
    m.set_instance_id("instance-" + std::to_string(i)); m.set_host("127.0.0.1");
    m.set_membership_port(20000 + 2*i); m.set_data_port(20001 + 2*i); return m;
}
rpc::Registration registration(unsigned i) {
    rpc::Registration r; r.set_run_id("run"); r.set_protocol_version(1);
    *r.mutable_member() = member(i); return r;
}
rpc::MembershipRequest request(const Snapshot& s, unsigned i) {
    rpc::MembershipRequest r; r.set_run_id(s.run_id());
    r.set_instance_id(s.members(i).instance_id()); r.set_roster_digest(s.roster_digest()); return r;
}
void run() {
    require(valid_lan_ipv4("192.168.1.2", false), "valid LAN address");
    for (const auto* bad : {"0.0.0.0", "127.0.0.1", "::", "1.2.3.999", "1.2.3.4.", "01.2.3.4", "224.1.1.1"})
        require(!valid_lan_ipv4(bad, false), "invalid advertised address");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    MembershipCoordinator c("run", member(0), 12, 4096, deadline);
    auto r = registration(1);
    auto bad = r; bad.set_run_id("old"); rejected([&] { c.admit(bad); });
    bad = r; bad.set_protocol_version(2); rejected([&] { c.admit(bad); });
    c.admit(r); require(c.admit(r).members_size() == 2, "retry added another member");
    bad = r; bad.mutable_member()->set_data_port(25000); rejected([&] { c.admit(bad); });
    bad = registration(2); bad.mutable_member()->set_data_port(20002);
    rejected([&] { c.admit(bad); });
    std::vector<std::thread> workers;
    for (unsigned i = 2; i < 12; ++i) workers.emplace_back([&, i] { c.admit(registration(i)); });
    for (auto& worker : workers) worker.join();
    auto s = c.snapshot();
    require(s.phase() == Snapshot::FROZEN && s.members_size() == 12, "roster did not freeze");
    for (int i = 0; i < 12; ++i) require(s.members(i).rank() == static_cast<unsigned>(i), "rank order");
    require(s.roster_digest() == roster_digest(s), "digest mismatch");
    rejected([&] { c.admit(registration(12)); });
    require(c.admit(r).members_size() == 12, "frozen registration retry");
    auto wrong = request(s, 0); wrong.set_roster_digest("wrong");
    rejected([&] { c.acknowledge(wrong, false); });
    rejected([&] { c.acknowledge(request(s, 0), true); });
    for (unsigned i = 0; i < 11; ++i) c.acknowledge(request(s, i), false);
    require(c.snapshot().phase() == Snapshot::FROZEN, "started before every ack");
    c.acknowledge(request(s, 11), false);
    require(c.snapshot().phase() == Snapshot::START_DATA, "missing start authorization");
    for (unsigned i = 0; i < 11; ++i) c.acknowledge(request(s, i), true);
    require(c.snapshot().phase() == Snapshot::START_DATA, "running before every ready");
    c.acknowledge(request(s, 11), true);
    c.acknowledge(request(s, 0), false);
    require(c.snapshot().phase() == Snapshot::RUNNING, "duplicate ack regressed phase");
    auto abort = request(s, 0); abort.set_reason("test failure");
    require(c.abort(abort).phase() == Snapshot::ABORTED, "abort not propagated");
    rejected([&] { c.acknowledge(request(s, 0), true); });
    MembershipCoordinator expired("run", member(0), 2, 4096, std::chrono::steady_clock::now());
    require(expired.snapshot().phase() == Snapshot::ABORTED, "missing worker deadline");
    MembershipCoordinator single("one", member(0), 1, 4096, deadline);
    auto one = single.snapshot();
    require(one.phase() == Snapshot::FROZEN, "single process freeze");
    single.acknowledge(request(one, 0), false); single.acknowledge(request(one, 0), true);
    require(single.snapshot().phase() == Snapshot::RUNNING, "single process readiness");
}
}
int main() {
    try { run(); std::cout << "Membership state tests passed\n"; return 0; }
    catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
