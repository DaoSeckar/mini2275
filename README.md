# pgaslite

`pgaslite` is a C++17 experiment in cross-process memory access using gRPC and
Protocol Buffers. It is not one-sided PGAS: the receiving process handles
each RPC.

## Current scope

The project is being restructured into a two-level PGAS library (shared memory
within a host, replication across hosts); see `docs/design-plan.md` for the
design and build order.

The public API is `include/pgaslite/pgaslite.hpp` (`initialize`, `finalize`,
`process_id`, `num_processes`, `barrier`, `quiet`, `register_block`,
`release_block`, `block_metadata`, `read`, `write`), implemented in
`src/pgaslite.cpp`. Reads and writes go through a `Replicator` strategy
(`src/strategies/`), chosen from `Config::strategy`. Only
`AccessMode::grpc_only` with `Strategy::baseline` is implemented: each process
stores the blocks it is home to, and accesses to other processes' blocks are
gRPC calls. `initialize`, `finalize`,
`register_block` and `release_block` are collective and include a barrier,
which process 0 coordinates.

The internal network layer is in place:

- `src/store/`: `BlockStore` interface and `HeapStore` (in-process blocks).
- `src/strategies/`: `Replicator` interface, replica placement
  (`(home + i) % n`), and `baseline` (one copy on the home). Strategies use
  only `BlockStore` and `Client`, never gRPC directly.
- `src/transport/`: `Server` (the `RegionService` gRPC handlers over a
  `BlockStore`) and `Client` (channel cache, `put`/`get` with deadlines).
- `src/common/`: shared size limits, endpoint formatting, channel setup.

The older `Node` API (`src/pgas.cpp`) is a thin wrapper over the same layer
and is kept for the original examples. `PeerTransport`
(`src/transport.cpp`, with `pgaslite_peer_demo`) is an earlier prototype with
bootstrap membership and Lamport-versioned prepare/accept, kept as reference
material for the replication strategies.

## Build and tests

Requires a C++17 compiler, CMake, gRPC C++, and Protocol Buffers. CMake invokes
`protoc` and `grpc_cpp_plugin` to generate the service code.

In VS Code, select the MSYS2 UCRT64 compiler kit, build the `all` target, then
run **CMake: Run Tests**. The tests are `pgaslite_tests`,
`pgaslite_transport_tests`, `pgaslite_network_tests`, `pgaslite_api_tests` and
`pgaslite_conformance_tests`; they run on loopback. `pgaslite_api_tests` and
`pgaslite_conformance_tests` fork one OS process per PGAS process and are not
built on Windows. The conformance tests run the same cases against every
implemented strategy.

## Demos

- `pgaslite_api_demo <self> <host:port>...`: the public API across hosts. Run
  it on every computer with the same peer list and a different `self`;
  process 0 writes to a block homed on the last process and every process
  reads it back.
- `pgaslite_net_owner` / `pgaslite_net_client`: one host serves a block over
  the network layer, another writes and reads it. Run them on two computers on
  a trusted LAN.
- `pgaslite_peer_demo`: the `PeerTransport` prototype; writes to and reads from
  two replicas manually. It does not demonstrate quorum guarantees.

The gRPC channel has no TLS or authentication. Do not expose it to an untrusted network. See the project source and CMake targets for implementation details.
