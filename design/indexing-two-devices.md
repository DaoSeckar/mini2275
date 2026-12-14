# Run the indexing demo on two Windows devices

Device 1 runs ranks 0, 1 and 2. Device 2 runs ranks 3 and 4. Use the same
current source and Release build on both devices. These instructions assume
PowerShell, Python 3, and the existing configured `build-vcpkg` directory on
each device. Run commands from the repository root. Do not copy a CMake build
directory between devices; use each device's existing build setup.

## 1. Build on both devices

```powershell
cmake --build build-vcpkg --config Release --target pgaslite_indexing_demo --parallel 4
```

If Device 2 does not have a compiler setup, copy the entire Release runtime
folder from Device 1, including its DLLs, plus `examples/run_indexing.ps1` and
`examples/indexing_data.py`. Keep the same directory structure. Both machines
must use compatible Windows x64 runtimes. Confirm the executable starts before
starting all five processes; running it without arguments prints a usage error.

Optional local verification on Device 1:

```powershell
python tests/indexing_smoke.py build-vcpkg/Release/pgaslite_indexing_demo.exe
```

This generates temporary data, launches five local processes, verifies every
key's count/sum/timestamps and ownership, and checks final empty queues.

## 2. Find the two LAN addresses

On each device:

```powershell
ipconfig
```

Find the IPv4 address of the network connecting the two devices. The examples
below use `10.0.0.10` for Device 1 and `10.0.0.20` for Device 2. Replace these
addresses everywhere. Do not use 127.0.0.1 or `--local-test` across devices.

| Device | Rank | Membership TCP port | Data TCP port | Input |
|---|---:|---:|---:|---|
| 1 | 0 | 7400 | 7401 | part-0.bin |
| 1 | 1 | 7410 | 7411 | part-1.bin |
| 1 | 2 | 7420 | 7421 | part-2.bin |
| 2 | 3 | 7430 | 7431 | part-3.bin |
| 2 | 4 | 7440 | 7441 | part-4.bin |

If Windows Firewall blocks the application, use an Administrator PowerShell
on the private LAN to add rules scoped to the other device. Device 1:

```powershell
New-NetFirewallRule -DisplayName 'PGAS indexing demo' -Direction Inbound -Action Allow -Protocol TCP -LocalPort 7400,7401,7410,7411,7420,7421 -RemoteAddress 10.0.0.20 -Profile Private
```

Device 2:

```powershell
New-NetFirewallRule -DisplayName 'PGAS indexing demo' -Direction Inbound -Action Allow -Protocol TCP -LocalPort 7430,7431,7440,7441 -RemoteAddress 10.0.0.10 -Profile Private
```

The library uses unauthenticated gRPC; this setup is for a trusted LAN.

## 3. Generate a small dataset first

Run once on Device 1:

```powershell
python examples/indexing_data.py generate --directory data/small --records 100003 --keys 1000000
```

This produces five files and `manifest.json`, about 25.6 MB total. Generation
streams to disk. Each record is 256 bytes: a numeric entity key, event ID,
timestamp, value, and payload. The format is binary little-endian, not CSV.
Each input shard contains consecutive events, independent of final ownership.
The index aggregates count, value sum, and earliest/latest timestamp by key.

Keep parts 0, 1 and 2 on Device 1. Copy parts 3 and 4 plus `manifest.json` to
`data\small` inside the repository on Device 2, using a USB drive or LAN share.
Do not feed the same part twice. Do not change any files after generation.

## 4. Start five terminals in order

Open three PowerShell terminals on Device 1 and two on Device 2. In every
terminal, change directory to that device's repository root.

Start the following commands one at a time. Wait for `REGISTERED rank=N`
before starting the next command. Each registered process waits for the other
processes. You have five minutes to launch them all. Keep every terminal open.

Device 1, terminal 1:

```powershell
.\examples\run_indexing.ps1 -Rank 0 -DeviceIP 10.0.0.10 -CoordinatorIP 10.0.0.10
```

Device 1, terminal 2:

```powershell
.\examples\run_indexing.ps1 -Rank 1 -DeviceIP 10.0.0.10 -CoordinatorIP 10.0.0.10
```

Device 1, terminal 3:

```powershell
.\examples\run_indexing.ps1 -Rank 2 -DeviceIP 10.0.0.10 -CoordinatorIP 10.0.0.10
```

Device 2, terminal 1:

```powershell
.\examples\run_indexing.ps1 -Rank 3 -DeviceIP 10.0.0.20 -CoordinatorIP 10.0.0.10
```

Device 2, terminal 2:

```powershell
.\examples\run_indexing.ps1 -Rank 4 -DeviceIP 10.0.0.20 -CoordinatorIP 10.0.0.10
```

If PowerShell blocks local scripts, use your organization's approved script
policy; you can also invoke the executable directly with the arguments shown
in `examples/run_indexing.ps1`.

## 5. Check results

All five terminals must end with `PASS rank=...` and no failure message.
The indexed counts differ by rank: each owns different keys. For the cluster,
total records read must equal total indexed, and total sent must equal total
received. Each rank writes under `results\small`:

- `pN.log`: final counts and total ingestion seconds.
- `pN.index.csv`: actual aggregate index, one row per owned key.
- `pN.metrics.csv`: metrics approximately once a second and a final sample.

Copy Device 2's `p3.*` and `p4.*` results into Device 1's `results\small`.
Then run on Device 1:

```powershell
python examples/indexing_data.py verify --manifest data/small/manifest.json --directory results/small
```

Success reads `PASS: all 100003 records accounted for ...`. This checks every
key's expected aggregate and rendezvous owner, not just a global count.

Inspect a process's latest measurements:

```powershell
Import-Csv results/small/p0.metrics.csv | Select-Object -Last 1 | Format-List
```

Read/write counts and bytes are cumulative API operations initiated by that
process. Local means its own block; another process on the same device is
still remote. Monitor reads and queue control writes are included. Latencies
are microseconds, separate for local/remote reads/writes, with p95 and p99
from bounded logarithmic histograms (approximately 1% bin precision, upper
bucket bounds; extreme overflow shares the last bucket). They are cumulative,
not per-second percentiles. Zero operations means percentile zero.

Queue depth includes committed unread payload bytes. Per-sender columns show
each lane; the self lane is unused. Polling samples can miss brief peaks.
Small runs may finish before the first full second. Final queue depth must be
zero. `resident_memory_bytes` reports the process working set on Windows and
resident pages on Linux. Ingestion time includes the final queue drain and
completion barrier, but excludes startup and writing the CSV index to disk.

## 6. Scale to 20 GiB after the small run passes

On Device 1, generate into a new directory (requires 20 GiB free disk):

```powershell
python examples/indexing_data.py generate --directory data/large --records 83886080 --keys 10000000
```

Generation may take time. Copy parts 3 and 4 to Device 2's `data\large`.
Repeat the five launch commands from step 4, adding these options to EACH:

```powershell
-DataDirectory .\data\large -OutputDirectory .\results\large -Keys 10000000
```

All five processes must use the same `-Keys`. Each process allocates a fixed
32 bytes per possible key (320 MB with ten million keys) plus approximately
5 MiB of queue blocks, bounded outgoing batches, and gRPC overhead. Thus the
main index allocations total about 960 MB on Device 1 and 640 MB on Device 2,
well below 16 GB and 8 GB. Observe working sets in metrics while scaling; OS,
RPC and output overhead are additional. Dataset payloads are never retained
in the index. Index output is CSV, so reserve extra disk space for results.

Gather the five large index files on Device 1 and verify:

```powershell
python examples/indexing_data.py verify --manifest data/large/manifest.json --directory results/large
```

## Queue behavior and failures

Ownership uses highest-score rendezvous hashing, without modulo assignment.
Each destination has a separate bounded single-writer lane for every sender.
A sender writes a batch payload, waits for acknowledgement, then publishes
its record count. The consumer clears the slot only after indexing it.

A side thread samples queue depth every 10 ms and writes metrics every second.
The ingestion thread checks its priority flag between batches. A lane at 20%
occupancy triggers draining. Checking each lane also protects against skew.
Senders waiting for a free slot service their own incoming queues to prevent
circular waits. EOF flushes partial batches and publishes an ordered end marker
to every destination. All markers must be consumed before completion.

If any process fails, stop all five with Ctrl+C, correct the problem, and
restart all five with a new output directory. There is no crash recovery.
Wrong launch order is rejected. Input keys outside the configured range and
truncated records fail explicitly. A queue stalled for two minutes fails;
the final drain timeout restarts whenever records arrive. Do not let either
device sleep. A startup timeout commonly means a wrong IP, firewall rule,
missing process, or wrong ports. A bind failure means the port is already used.

To remove only the firewall rules created above, run as administrator:

```powershell
Get-NetFirewallRule -DisplayName 'PGAS indexing demo' | Remove-NetFirewallRule
```
