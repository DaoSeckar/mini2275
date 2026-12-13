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
`release_block`, `block_metadata`, `read`, `write`, `compare_exchange`),
implemented in `src/pgaslite.cpp`. Distribution is `Strategy::baseline` (one
home per block). Access mode is `Config::mode`:

- **Mode A** (`grpc_only`): every non-own access is gRPC (including same-host
  loopback).
- **Mode B** (`shared_memory`): each process owns a shared segment; same-host
  peers `memcpy` under a per-block lock (0 data RPCs); other hosts still use
  gRPC. Own-home and same-host ops use `Block::data_offset` (no name-map on
  the hot path).

`initialize`, `finalize`, `register_block` and `release_block` are collective
and include a barrier coordinated by process 0.

Layout:

- `src/store/`: `HeapStore` (Mode A) and `SegmentStore` (Mode B).
- `src/shm/`: segment layout, block lock, `LocalPeers`.
- `src/strategies/`: `baseline` (own / same-host / remote).
- `src/transport/`: gRPC `Server` / `Client`.
- `src/common/`: size limits, endpoints, barrier coordinator.

The older `Node` API (`src/pgas.cpp`) is a thin wrapper over the same layer
and is kept for the original examples. `PeerTransport`
(`src/transport.cpp`, with `pgaslite_peer_demo`) is an earlier prototype with
bootstrap membership and Lamport-versioned prepare/accept, kept as reference
material for the replication strategies.

## Build and tests

Requires a C++17 compiler, CMake, gRPC C++, and Protocol Buffers
(`brew install cmake grpc protobuf` on macOS). From the repo root:

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

The binary is `build/pgaslite_bench`. POSIX-only suites (API, conformance,
failure, segment/Mode B, bench smoke) are skipped on Windows. Conformance
loops Mode A and Mode B; failure tests check bounded `unavailable` /
`timeout` and barriers that name the missing process.

## Benchmark

`pgaslite_bench` measures read, write and `compare_exchange` latency. Start
**one OS process per PGAS process** with the same `--peers` and a different
`--self` (background with `&`, then `wait`). Give each process its own
`--csv` file.

Locality classes in the CSV:

| `locality` | Meaning |
|---|---|
| `local` | Block homed on this process |
| `same_host` | Block homed on another process on the same node (Mode A: gRPC loopback; Mode B: shared-memory `memcpy`) |
| `remote` | Block homed on another node (always gRPC) |
| `all` | Every timed op in the run |

### Quick run (both modes)

```bash
cmake -S . -B build && cmake --build build -j --target pgaslite_bench
./scripts/run_bench_modes.sh
# CSVs under ./bench_out/  (mode_a-p*.csv, mode_b-p*.csv)
```

Or only the ctest smoke: `ctest --test-dir build -R pgaslite_bench_smoke --output-on-failure`.

### Mode A (`grpc_only`) — loopback example

Three processes, each treated as its own host (`--procs-per-host 1`), so
non-local traffic is `remote` gRPC:

```bash
mkdir -p bench_out
PEERS=127.0.0.1:7700,127.0.0.1:7701,127.0.0.1:7702

./build/pgaslite_bench --peers "$PEERS" --self 0 --bind 127.0.0.1 \
  --mode grpc_only --procs-per-host 1 --local 50 --same-host 0 \
  --op mixed --ops 2000 --warmup 200 --csv bench_out/a-p0.csv &
./build/pgaslite_bench --peers "$PEERS" --self 1 --bind 127.0.0.1 \
  --mode grpc_only --procs-per-host 1 --local 50 --same-host 0 \
  --op mixed --ops 2000 --warmup 200 --csv bench_out/a-p1.csv &
./build/pgaslite_bench --peers "$PEERS" --self 2 --bind 127.0.0.1 \
  --mode grpc_only --procs-per-host 1 --local 50 --same-host 0 \
  --op mixed --ops 2000 --warmup 200 --csv bench_out/a-p2.csv &
wait
cat bench_out/a-p0.csv
```

### Mode B (`shared_memory`) — loopback example

Four processes, two per host (`--procs-per-host 2`): `local`, `same_host`
(shared segment), and `remote` (gRPC). Use the same `--job` on every process:

```bash
mkdir -p bench_out
PEERS=127.0.0.1:7800,127.0.0.1:7801,127.0.0.1:7802,127.0.0.1:7803
JOB=pgl$$

for s in 0 1 2 3; do
  ./build/pgaslite_bench --peers "$PEERS" --self $s --bind 127.0.0.1 \
    --mode shared_memory --procs-per-host 2 --job "$JOB" \
    --local 50 --same-host 25 \
    --op mixed --ops 2000 --warmup 200 --csv bench_out/b-p$s.csv &
done
wait
cat bench_out/b-p0.csv
```

### Flags

| Flag | Meaning (default) |
|---|---|
| `--mode grpc_only\|shared_memory` | Access mode (`grpc_only`) |
| `--op read\|write\|cas\|mixed` | Operation; `mixed` uses `--mix` (mixed) |
| `--mix PCT` | Read percentage for `--op mixed` (95) |
| `--local PCT` | Share of operations on the block homed on this process (50) |
| `--same-host PCT` | Share on same-host peers (not self); remainder is remote. If omitted, non-local homes are uniform over every other process |
| `--procs-per-host N` | Group consecutive peers into nodes of size N. Omit to use the host part of each `--peers` entry |
| `--job NAME`, `--segment-size BYTES` | Mode B segment prefix and size (`pgl`, 64 MiB) |
| `--size BYTES` | Bytes per read/write; `cas` is always 8 (64) |
| `--ops N`, `--warmup N` | Timed and untimed operations (10000, 1000) |
| `--csv FILE` | Append results; a header is written if the file is new |
| `--bind ADDR` | Server listen address (0.0.0.0) |

CSV columns: `mode,strategy,processes,self,op,locality,size,ops,p50_us,p99_us,mean_us,ops_per_s`.
Latencies are microseconds; `ops` is the number of timed calls in that row.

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

## Transport benchmark

`pgaslite_transport_benchmark` measures the synchronous `HeapStore` and gRPC
transport paths with payloads from 8 bytes through 1 MiB by default. It reports
mean, p50, p95, and p99 operation latency plus operations/s and MiB/s as CSV.
The `self` mode compares direct in-process store calls with gRPC over loopback;
the `server` and `client` modes allow the same client-side measurements against
a peer on another computer. Warmups happen before samples are collected, and
read results are verified against the written payload. The direct-store mode
groups operations into batches to get above clock resolution; its latency
percentiles are per-batch averages, while each gRPC sample is one RPC.

Build the target, then run a loopback comparison:

```powershell
cmake --build build --target pgaslite_transport_benchmark
.\build\pgaslite_transport_benchmark.exe self 100 20 > .\build\transport-loopback.csv
```

For a two-host run, start `server 0.0.0.0 17600` on the server computer and run
`client <server-LAN-IP> 17600 100 20` on the client. Allow the chosen TCP port
through the trusted-network firewall. Both commands can set a maximum payload
size in bytes; use `8388608` to include the 8 MiB case (the server's default
block is large enough). Keep separate loopback and LAN results. These are
single-threaded synchronous operations, not concurrent throughput or
quorum/replication benchmarks. A call's latency includes client-side gRPC
serialization, network/loopback transport, server dispatch and store access,
and response processing; it does not isolate those components.

Mode B shared memory is supported on POSIX and Windows. Windows mappings use
named objects scoped to the current Windows session and are released when the
last process closes its handle; unlike POSIX shared memory, an active mapping
cannot be unlinked by name while other processes still hold it.

The gRPC channel has no TLS or authentication. Do not expose it to an untrusted network. See the project source and CMake targets for implementation details.
