# pgaslite

`pgaslite` is a C++17 experiment in cross-process memory access using gRPC and
Protocol Buffers. It is not one-sided PGAS: the receiving process handles
each RPC.

## Current scope

The project is being restructured into a two-level PGAS library (shared memory
within a host, replication across hosts); see `docs/design-plan.md` for the
design and build order.

The internal network layer is in place:

- `src/store/`: `BlockStore` interface and `HeapStore` (in-process blocks).
- `src/transport/`: `Server` (the `RegionService` gRPC handlers over a
  `BlockStore`) and `Client` (channel cache, `put`/`get` with deadlines).
- `src/common/`: shared size limits, endpoint formatting, channel setup.

The public `Node` API (`src/pgas.cpp`) is the original single-owner
implementation and has not yet been moved onto this layer. `PeerTransport`
(`src/transport.cpp`, with `pgaslite_peer_demo`) is an earlier prototype with
bootstrap membership and Lamport-versioned prepare/accept, kept as reference
material for the replication strategies.

## Build and tests

Requires a C++17 compiler, CMake, gRPC C++, and Protocol Buffers. CMake invokes
`protoc` and `grpc_cpp_plugin` to generate the service code.

In VS Code, select the MSYS2 UCRT64 compiler kit, build the `all` target, then
run **CMake: Run Tests**. The tests are `pgaslite_tests`,
`pgaslite_transport_tests` and `pgaslite_network_tests`; they run on loopback.

## Demos

- `pgaslite_net_owner` / `pgaslite_net_client`: one host serves a block over
  the network layer, another writes and reads it. Run them on two computers on
  a trusted LAN.
- `pgaslite_peer_demo`: the `PeerTransport` prototype; writes to and reads from
  two replicas manually. It does not demonstrate quorum guarantees.

The gRPC channel has no TLS or authentication. Do not expose it to an untrusted network. See the project source and CMake targets for implementation details.
