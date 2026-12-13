#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace pgaslite {

// These are local observations, not proof of a peer's present integrity.
enum class ProcessStatus { unknown, healthy, corrupt };
enum class ProcessFailure { none, timeout, unavailable, invalid_response, remote_error };

struct ProcessState {
    std::size_t rank = 0;
    std::string endpoint;
    ProcessStatus status = ProcessStatus::unknown;
    ProcessFailure last_failure = ProcessFailure::none;
    std::uint64_t successful_operations = 0;
    std::uint64_t failed_operations = 0;
};

using StateVector = std::vector<ProcessState>;

// Local observation snapshot, in Config::peers / p0-assigned rank order.
// Corrupt is a sticky suspicion, not a consensus verdict. Reading this vector
// sends no RPCs. Retained after finalize/runtime startup failure. A newly
// constructed runtime replaces it; rejected configuration leaves it unchanged.
// Empty before a runtime has been constructed. No vector exists during LAN
// discovery before initialize() establishes the fixed rank roster.
StateVector state_vector();

}
