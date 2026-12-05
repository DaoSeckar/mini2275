# pgaslite

`pgaslite` is a small C++17 experiment in cross-process, cross-host memory
regions. A process creates named byte regions; another process can read or
write a bounded range using the owner's network endpoint. Communication uses
gRPC with Protocol Buffers; the owner handles each RPC, so this is not
one-sided PGAS.

## Semantics and limits

- `put` returns after the remote owner has applied the bytes and acknowledged
  the operation. It is not fire-and-forget.
- `get` reads the owner's current region contents.
- Each transfer is applied atomically relative to other transfers at that
  owner. Concurrent overlapping writes have no defined ordering, and multiple
  calls do not form a transaction.
- Regions are zero-initialized, owned by one process, and addressed by name
  plus byte offset. Native pointers and language objects are never sent.
- Regions are process-local and are not replicated. A peer failure makes its
  regions unavailable; this version does not provide consensus, recovery,
  discovery, encryption, or authentication.
- Each transfer is between 1 byte and 64 MiB. Region names are limited to
  1024 bytes. Out-of-range access is reported as an exception.
- The protobuf service validates region names, transfer sizes, and memory
  bounds on the owner.

## Dependencies, build, and automated tests

Requires a C++17 compiler, CMake 3.16+, gRPC C++ and Protocol Buffers C++
development packages with CMake package config files. CMake runs `protoc` and
the gRPC C++ plugin to generate the service code.

On Windows with MSYS2, install the UCRT64 packages from an **MSYS2 UCRT64**
terminal:

```bash
pacman -S --needed mingw-w64-ucrt-x86_64-gcc mingw-w64-ucrt-x86_64-cmake mingw-w64-ucrt-x86_64-grpc mingw-w64-ucrt-x86_64-protobuf
```

Open the repository in VS Code from that environment, or ensure CMake Tools is
using the MSYS2 UCRT64 compiler and CMake installation. Configure and build:

```text
cmake -S . -B build -G "MinGW Makefiles" -DCMAKE_PREFIX_PATH=C:/msys64/ucrt64
cmake --build build
```

To run the automated test in VS Code, open the CMake sidebar, build the
`pgaslite_tests` target, then choose **CMake: Run Tests** from the Command
Palette (or run it from Test Explorer). The `pgaslite_tests` test starts two
nodes on loopback and checks remote put/get, zero initialization, missing
regions, bounds errors, duplicate region creation, and zero-length transfers.
It does not test communication between two physical computers.

## Run the owner and client yourself

The owner and client examples are separate programs. After building, open two
PowerShell terminals in the repository root. These paths are for the
single-configuration MinGW Makefiles generator:

```powershell
# Terminal 1: start the owner and expose its records region
.\build\pgaslite_owner.exe 127.0.0.1 7400
```

In the second terminal, run the client:

```powershell
.\build\pgaslite_client.exe 127.0.0.1 7400
```

Expected client output:

```text
Read 4 bytes: 0x10 0x20 0x30 0x40
```

Press Ctrl+C in terminal 1 to stop the owner.

To test on two computers on the same trusted network, install the same
dependencies and build on both computers. On the owner computer, find its LAN
IPv4 address with `ipconfig`, allow inbound TCP port 7400 in its firewall, and
start the server listening on all interfaces:

```powershell
.\build\pgaslite_owner.exe 0.0.0.0 7400
```

On the client computer, replace the example address with the owner's LAN IP:

```powershell
.\build\pgaslite_client.exe 192.168.1.25 7400
```

The client should print the four bytes shown above. The gRPC channel currently
uses insecure credentials; keep this test on a trusted network and do not
expose the service to the public internet.
