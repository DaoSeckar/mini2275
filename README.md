# pgaslite

`pgaslite` is a C++17 experiment in cross-process memory access using gRPC and
Protocol Buffers. It is not one-sided PGAS: the receiving process handles
each RPC.

## Current scope

The project is being restructured into a two-level PGAS library (shared memory
within a host through one segment per process, a single owner per block
across hosts); see `docs/design-plan.md` for the
design and build order.

The public API is `include/pgaslite/pgaslite.hpp` (`initialize`, `finalize`,
`process_id`, `num_processes`, `barrier`, `quiet`, `register_block`,
`release_block`, `block_metadata`, `read`, `write`, `compare_exchange`), implemented in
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
`pgaslite_transport_tests`, `pgaslite_network_tests`, `pgaslite_barrier_tests`,
`pgaslite_api_tests`, `pgaslite_conformance_tests`, `pgaslite_failure_tests`
and `pgaslite_bench_smoke`; they run on loopback. The API, conformance and
failure tests fork one OS process per PGAS process and, like the benchmark
smoke test, are not built on Windows. The conformance tests run the same cases
against every implemented strategy; the failure tests kill or stop one of
three processes and check that the survivors get bounded `unavailable` /
`timeout` errors and a barrier error naming the missing process.

## Benchmark

`pgaslite_bench` measures read, write and `compare_exchange` latency through
the public API. Start one instance per process with the same `--peers` list
and a different `--self`:

```
pgaslite_bench --peers 10.0.0.1:7700,10.0.0.2:7700,10.0.0.3:7700 --self 0 \
               --op mixed --mix 95 --local 50 --size 64 --ops 20000 --warmup 1000 \
               --csv out.csv
```

| Flag | Meaning (default) |
|---|---|
| `--op read\|write\|cas\|mixed` | Operation; `mixed` uses `--mix` (mixed) |
| `--mix PCT` | Read percentage for `--op mixed` (95) |
| `--local PCT` | Share of operations on the block homed on this process; the rest go to blocks homed elsewhere, chosen uniformly (50) |
| `--size BYTES` | Bytes per read/write; `cas` is always 8 (64) |
| `--ops N`, `--warmup N` | Timed and untimed operations (10000, 1000) |
| `--csv FILE` | Append results; a header is written if the file is new |
| `--bind ADDR` | Server listen address (0.0.0.0) |

Every process registers one block homed on itself; there is a barrier before
and after the timed section. Results are reported per operation type, split
into `local` and `remote`, plus an `all` row. CSV columns: `mode, strategy,
processes, self, op, locality, size, ops, p50_us, p99_us, mean_us,
ops_per_s`. For `local`/`remote` rows `ops_per_s` is operations divided by the
time spent in them; for the `all` row it is operations divided by the
wall-clock time of the timed section. When several processes share a machine,
give each its own `--csv` file. `scripts/bench_smoke.sh` runs three processes
on loopback (`ctest -R bench`).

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
