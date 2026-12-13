# Per-process state vector

Every runtime created by `pgaslite::initialize()` (including LAN bootstrap) owns
a thread-safe vector in `Config::peers` order. LAN ranks are assigned by p0.
`pgaslite::state_vector()` returns a copy of the calling process's observations;
it performs no network operations and is not collective.

```cpp
#include "pgaslite/pgaslite.hpp"

// Call after an operation, including from its Error handler.
auto states = pgaslite::state_vector();
for (const auto& peer : states) {
    if (peer.status == pgaslite::ProcessStatus::corrupt) {
        // Application decides how to use this local observation.
        // peer.rank, peer.endpoint, peer.last_failure,
        // peer.successful_operations and peer.failed_operations are available.
    }
}
```

Each entry starts `unknown`, except self starts `healthy`. A successful operation
marks its target `healthy`. A qualifying failure marks its target `corrupt`.
The flag is sticky for the lifetime of that runtime: later successes increment
the success count but do not clear the flag or the most recent failure reason.
Separate processes can report different vectors for the same roster.

| Observation | Result |
| --- | --- |
| Successful read, write or CAS | Increment target success count; mark healthy unless already corrupt |
| CAS comparison mismatch | Normal success; the returned previous value is preserved |
| Data operation deadline expires | Mark owner corrupt with `timeout` |
| Data owner unreachable / RPC unavailable | Mark owner corrupt with `unavailable` |
| Read response has the wrong byte count | Mark owner corrupt with `invalid_response` |
| Other transport/server error | Mark owner corrupt with `remote_error` |
| Invalid arguments, unknown handles, out-of-range access, zero-byte no-op | No observation |
| Remote INVALID_ARGUMENT, NOT_FOUND or OUT_OF_RANGE | Preserve application error; no observation |
| Successful bootstrap data Ping | Record success for that rank |
| Failed bootstrap data Ping | Record timeout, unavailable or remote_error before startup cleanup |
| Worker barrier succeeds | Record success for p0 |
| Worker barrier reports unavailable or other transport/server error | Flag p0 |
| Collective barrier timeout | No attribution: any missing participant could cause it |

Successful local data operations increment self's success count. p0's local
barrier does not identify a remote target. Register/release observe only their
barrier interaction. Quiet, metadata lookup and reading the vector add no
observations. Counts are per public data operation, not per transfer chunk;
`failed_operations` counts qualifying failures, not all exceptions. A chunked
operation may partially finish before a later chunk fails, as before this change.
Errors still throw the existing `pgaslite::Error` after the observation is saved.

Snapshots are independent copies and can be read concurrently with data
operations. The last vector remains accessible after finalize or runtime startup
failure. Constructing a new runtime resets it; configuration validation failure
does not erase the previous vector. Before the first runtime is constructed,
the vector is empty. LAN discovery failures before runtime construction have no
rank vector. Membership control traffic before that point is not tracked.

`corrupt` means locally suspected from a failed or invalid interaction, not proof
of malicious behavior. Network failure and slowness can also cause it. A peer
that returns plausible but incorrect bytes or lies about applying a write cannot
be detected by this protocol. There are no background probes, automatic removals,
elections, shared verdicts or consensus decisions. The caller receives observations
and decides what to do. This API instruments the PGAS runtime and LAN bootstrap;
the separate legacy `Node` / `PeerTransport` API is not instrumented.

## Verification

`pgaslite_process_state_tests` uses controlled gRPC peers to inject malformed
responses, timeouts, unavailability and server errors through the public API.
It also checks concurrent updates/snapshots, sticky flags, correct attribution,
ordinary application errors, actual peer disconnects, finalization and reset.
`pgaslite_lan_startup_tests` verifies each real process has the expected healthy
rank vector during the one- and three-process end-to-end demonstrations.

Run locally on loopback; the fault-injection servers do not bind LAN interfaces:

```powershell
cmake --build build-vcpkg --config Release --parallel 4
ctest --test-dir build-vcpkg -C Release --output-on-failure
```
