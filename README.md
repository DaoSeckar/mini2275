# pgaslite

`pgaslite` is a C++17 experiment in cross-process memory access using gRPC and
Protocol Buffers. It is not one-sided PGAS: the receiving process handles
each RPC.

## Current scope

The project contains an initial gRPC peer transport with bootstrap membership,
per-block serialized replica workers, Lamport-versioned prepare/accept
operations, request deduplication, and read repair. A small peer demo writes
to and reads from two replicas.

This is not yet a complete PGAS runtime. Fixed replica-set placement, quorum
coordination, a public quorum read/write/CAS API, automatic read repair, and
failure recovery remain future integration work. The original owner/client
example is a separate single-owner RPC smoke test.

## Build and tests

Requires a C++17 compiler, CMake, gRPC C++, and Protocol Buffers. CMake invokes
`protoc` and `grpc_cpp_plugin` to generate the service code.

In VS Code, select the MSYS2 UCRT64 compiler kit, build the `all` target, then
run **CMake: Run Tests**. The tests are `pgaslite_tests` and
`pgaslite_transport_tests`; they run on loopback.

## Demo

Build the `pgaslite_peer_demo` target. It can run a bootstrap and peer on one
computer or on two computers on a trusted LAN. The demo manually performs
replica operations and verifies that the two replicas return matching bytes
and versions; it does not demonstrate quorum guarantees.

The gRPC channel has no TLS or authentication. Do not expose it to an untrusted network. See the project source and CMake targets for implementation details.
