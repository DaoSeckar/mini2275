# Six-process message test on two Windows devices

This test sends the exact text **Hello Word** once along this chain:

```text
Device 1                              Device 2
p0 (0) --> p1 (1) --> p2 (2) --------> p3 (3) --> p4 (4) --> p5 (5)
```

Numbers in parentheses are counters after each process handles the message.
p0 sends counter 0. Each receiver prints the message, increments the counter
once, and forwards it. p5 finishes at 5; there is no repeating loop. Every
process prints its block metadata and its local process-state vector. All six
processes verify all six final mailbox records before reporting PASS.

## 1. Prepare a small, trusted test network

- Use two Windows x64 devices on the same trusted private LAN, preferably your
  own router or an isolated lab switch. Both must be able to reach each other.
- Use only this dummy message and temporary memory. This prototype uses
  unauthenticated, unencrypted RPCs and has no consensus or automatic recovery.
- Keep Windows Firewall enabled. Do not use public/guest Wi-Fi, enable router
  port forwarding, or expose these ports to the Internet.
- Run the demo as an ordinary user. Only the temporary firewall setup/cleanup
  requires an Administrator PowerShell window.
- Prevent sleep for the short test. Do not run another copy of this experiment
  on the same ports. If one process fails, stop all six and restart from p0.

In PowerShell on each device, run:

```powershell
ipconfig
Get-NetConnectionProfile
```

Write down the IPv4 address of the Ethernet/Wi-Fi adapter connected to your test
LAN. Do not use 127.0.0.1, a VPN adapter, or a virtual-machine adapter. The test
adapter should have a **Private** network profile. If this is your own trusted
test network, choose Private in that adapter's Windows network settings. Do not
change an organization's managed network policy to run this test.

The commands below use example addresses. **Replace them everywhere with the
actual addresses; do not change your devices' IP settings to match the examples.**

| Device | Example IPv4 | Processes | Membership / data TCP ports |
| --- | --- | --- | --- |
| Device 1 | 192.168.1.10 | p0 | 7400 / 7401 |
| Device 1 | 192.168.1.10 | p1 | 7402 / 7403 |
| Device 1 | 192.168.1.10 | p2 | 7404 / 7405 |
| Device 2 | 192.168.1.11 | p3 | 7406 / 7407 |
| Device 2 | 192.168.1.11 | p4 | 7408 / 7409 |
| Device 2 | 192.168.1.11 | p5 | 7410 / 7411 |

## 2. Put the same executable and DLLs on both devices

Use the prepared `build-vcpkg/lan-chain-kit.zip`. Copy it to both devices and
extract its contents into a folder you own, for example
`$env:USERPROFILE\pgas-lan-test`. The EXE, all DLLs and this guide should be
directly inside that folder. Do not copy only the EXE. No compiler, Python or
vcpkg is needed on device 2 to run the packaged test.

If Windows reports a missing `VCRUNTIME` or `MSVCP` library, install the supported
**x64 Visual C++ Redistributable** from
[Microsoft's official download page](https://learn.microsoft.com/en-us/cpp/windows/latest-supported-vc-redist/).
Do not download individual DLLs from third-party sites.

If rebuilding on the development device, use the existing configured build:

```powershell
cmake --build build-vcpkg --config Release --parallel 4
ctest --test-dir build-vcpkg -C Release --output-on-failure -R pgaslite_lan_chain_tests
```

The executable is `build-vcpkg\Release\pgaslite_lan_chain.exe`. The automated
test starts six real processes on loopback; it cannot verify your router or
second device. After rebuilding, update the package/copy the new EXE and all
Release DLLs to both devices so both run exactly the same version.

## 3. Allow only the test program, ports and devices

In an **Administrator PowerShell** on **device 1**, run the following after
replacing the two IP addresses. Adjust the folder if you extracted elsewhere.

```powershell
$testExe = (Resolve-Path "$env:USERPROFILE\pgas-lan-test\pgaslite_lan_chain.exe").Path
New-NetFirewallRule -Name "PGAS-LAN-Chain-Test" -DisplayName "PGAS LAN chain test" -Direction Inbound -Action Allow -Profile Private -Protocol TCP -LocalPort 7400,7401,7402,7403,7404,7405 -LocalAddress 192.168.1.10 -RemoteAddress 192.168.1.10,192.168.1.11 -Program $testExe
```

In an **Administrator PowerShell** on **device 2**, run:

```powershell
$testExe = (Resolve-Path "$env:USERPROFILE\pgas-lan-test\pgaslite_lan_chain.exe").Path
New-NetFirewallRule -Name "PGAS-LAN-Chain-Test" -DisplayName "PGAS LAN chain test" -Direction Inbound -Action Allow -Profile Private -Protocol TCP -LocalPort 7406,7407,7408,7409,7410,7411 -LocalAddress 192.168.1.11 -RemoteAddress 192.168.1.10,192.168.1.11 -Program $testExe
```

These rules include the device's own LAN address because processes on the same
device also communicate. The rules apply only on the Private profile, to this
executable, these ports and these source addresses. Avoid accepting an additional
broad app rule from a Windows Firewall popup. Existing broader rules still apply;
the scoped rule does not override them. If your device has managed outbound or
block rules, ask the network administrator to permit this specific test.
See [Microsoft's firewall rule reference](https://learn.microsoft.com/en-us/powershell/module/netsecurity/new-netfirewallrule).

Close the Administrator windows after setup. The six process windows below
should be ordinary PowerShell windows.

## 4. Open three PowerShell windows on each device

In **each of the six windows**, run:

```powershell
Set-Location "$env:USERPROFILE\pgas-lan-test"
```

Each window runs one command and stays attached to that process. Do not paste
all three launch commands into one window: the first command waits for peers.

Start the processes in the exact order below. **Wait for `REGISTERED rank=N`
in the current window before launching the next process.** You do not need to
wait for RUNNING yet. p0 assigns ranks in admission order; `--expect-rank`
checks this order and aborts startup if it is wrong.

You have five minutes from starting p0 to launch all six. Open all six windows
and have the commands ready first.

### Device 1, window 1: start p0

```powershell
.\pgaslite_lan_chain.exe p0 --ip 192.168.1.10 --membership-port 7400 --data-port 7401 --count 6 --expect-rank 0 2>&1 | Tee-Object -FilePath p0.log
```

Wait for `REGISTERED rank=0`. p0 is the first test process and also hosts
membership/discovery; there is no seventh operator process.

### Device 1, window 2: start p1

```powershell
.\pgaslite_lan_chain.exe worker --ip 192.168.1.10 --membership-port 7402 --data-port 7403 --bootstrap 192.168.1.10:7400 --expect-rank 1 2>&1 | Tee-Object -FilePath p1.log
```

Wait for `REGISTERED rank=1`.

### Device 1, window 3: start p2

```powershell
.\pgaslite_lan_chain.exe worker --ip 192.168.1.10 --membership-port 7404 --data-port 7405 --bootstrap 192.168.1.10:7400 --expect-rank 2 2>&1 | Tee-Object -FilePath p2.log
```

Wait for `REGISTERED rank=2`.

### Device 2, window 1: start p3

```powershell
.\pgaslite_lan_chain.exe worker --ip 192.168.1.11 --membership-port 7406 --data-port 7407 --bootstrap 192.168.1.10:7400 --expect-rank 3 2>&1 | Tee-Object -FilePath p3.log
```

Wait for `REGISTERED rank=3`.

### Device 2, window 2: start p4

```powershell
.\pgaslite_lan_chain.exe worker --ip 192.168.1.11 --membership-port 7408 --data-port 7409 --bootstrap 192.168.1.10:7400 --expect-rank 4 2>&1 | Tee-Object -FilePath p4.log
```

Wait for `REGISTERED rank=4`.

### Device 2, window 3: start p5

```powershell
.\pgaslite_lan_chain.exe worker --ip 192.168.1.11 --membership-port 7410 --data-port 7411 --bootstrap 192.168.1.10:7400 --expect-rank 5 2>&1 | Tee-Object -FilePath p5.log
```

All workers receive p0's LAN IP through `--bootstrap`; no broadcast discovery
or separate operator is used. Do not pass `--local-test` for this real LAN run.

## 5. Check the result

Once p5 joins, bootstrap finishes automatically and the message passes once.
Expected message lines:

```text
p0: SENT from=p0 to=p1 message="Hello Word" counter=0
p1: RECEIVED process=p1 from=p0 message="Hello Word" received_counter=0 counter=1
p2: RECEIVED process=p2 from=p1 message="Hello Word" received_counter=1 counter=2
p3: RECEIVED process=p3 from=p2 message="Hello Word" received_counter=2 counter=3
p4: RECEIVED process=p4 from=p3 message="Hello Word" received_counter=3 counter=4
p5: RECEIVED process=p5 from=p4 message="Hello Word" received_counter=4 counter=5
```

The `pN:` labels above identify the window; they are not part of the program's
output. Cross-window print order can vary slightly because forwarding is
acknowledged independently of console output.

Each window prints block details, for example p3:

```text
BLOCK process=p3 name=process/3/memory handle=4 owner=p3 size=4096 endpoint=192.168.1.11:7407 replicas=p3 version=0
LAYOUT counter=0..7 ready=8..15 message=16..26 (byte offsets)
```

The handle is a block-index entry, not an OS pointer. `owner` identifies the
process responsible for memory writes and atomic operations. `version=0` is
the baseline metadata value, not the message counter. The ready flag publishes
the completed message after the owner acknowledges its payload and counter.
Each mailbox has only one sender in this test; it is not a general message queue.

**Pass criteria:**

1. Exactly six ranks, p0 through p5, appear in the intended windows.
2. All RUNNING lines have the same `run` and `digest` values.
3. Every block is 4096 bytes, has its own rank as owner and replica, and its
   handle equals rank + 1.
4. The message remains exactly `Hello Word`; counters progress 0,1,2,3,4,5.
5. Each window prints six STATE lines with `status=healthy`, `failure=none`
   and `failures=0`. Success counts can differ because polling/timing differ.
6. Each ends with `PASS rank=N final_counter=5 verified_blocks=6`, and returns
   to the PowerShell prompt. `$LASTEXITCODE` should be 0 in each window.

The program validates every stored message/counter before PASS, releases its
blocks collectively, and exits. Logs remain; the memory blocks do not persist.

On each device you can collect the important log lines with:

```powershell
Select-String -Path p*.log -Pattern 'RUNNING|BLOCK process|RECEIVED|PASS rank|CHAIN failure|status=corrupt'
```

This happy-path test should have no corrupt peers. A local `corrupt` flag is
only an observation from a failed interaction, not a consensus verdict. A
process that only waits on its own mailbox cannot identify a failed predecessor
without contacting it. There are no background failure probes.

## 6. If something fails, stop and restart safely

Press **Ctrl+C in each of the six process windows**, wait for the prompts, and
keep the log files for diagnosis. Do not restart just one worker into the old
run. A missing mailbox times out after 60 seconds; collective waits may last
up to the remaining startup-derived timeout, so Ctrl+C is the simple way to
stop the whole failed experiment. Do not kill unrelated applications or disable
the firewall to make the test pass.

| Symptom | Check |
| --- | --- |
| Missing DLL / program does not open | Copy the whole kit; check the x64 Visual C++ runtime |
| Cannot start membership or data listener | Correct local IPv4; no prior test still using these ports |
| Workers cannot register | Correct p0 IP/7400, Private profile, both firewall rules, no guest Wi-Fi client isolation |
| Registration succeeds but startup fails | All data ports must be reachable in both directions; membership alone is not enough |
| Expected rank differs from assigned rank | Stop all; start in order and wait for each REGISTERED line |
| Bootstrap deadline exceeded | All six must join within five minutes; pre-open the windows |
| Corrupt entry / RPC failure / no message | Save logs and restart all six after fixing connectivity; no automatic recovery |

While p0 is running, device 2 can check its membership TCP port:

```powershell
Test-NetConnection -ComputerName 192.168.1.10 -Port 7400
```

Look for `TcpTestSucceeded: True`; this checks connectivity only. Data ports
are not listening until bootstrap reaches the data startup phase, and all ports
close after the demo exits. A test against a stopped process is expected to fail.
See [Microsoft's Test-NetConnection reference](https://learn.microsoft.com/en-us/powershell/module/nettcpip/test-netconnection).

For a simple negative test, start only p0 with `--count 6 --timeout-ms 10000`.
It should report `CHAIN failure` and exit nonzero after about ten seconds, with
no PASS. No process can identify a corrupt peer before a rank roster exists.
The automated test also checks wrong-rank startup rejection.

## 7. Remove the temporary firewall rule

After stopping all test processes, run this in **Administrator PowerShell on
both devices**:

```powershell
Remove-NetFirewallRule -Name "PGAS-LAN-Chain-Test"
```

This removes only the named test rule. Keep your logs; do not remove other
firewall rules. See [Microsoft's removal reference](https://learn.microsoft.com/en-us/powershell/module/netsecurity/remove-netfirewallrule).
