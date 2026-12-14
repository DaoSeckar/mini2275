param(
    [Parameter(Mandatory=$true)][ValidateRange(0,4)][int]$Rank,
    [Parameter(Mandatory=$true)][string]$DeviceIP,
    [Parameter(Mandatory=$true)][string]$CoordinatorIP,
    [string]$DataDirectory = '.\data\small',
    [string]$OutputDirectory = '.\results\small',
    [ValidateRange(1,10000000)][int]$Keys = 1000000,
    [string]$Executable = '.\build-vcpkg\Release\pgaslite_indexing_demo.exe'
)
$ErrorActionPreference = 'Stop'
if (!(Test-Path -LiteralPath $Executable)) { throw "Executable missing: $Executable" }
$inputFile = Join-Path $DataDirectory "part-$Rank.bin"
if (!(Test-Path -LiteralPath $inputFile)) { throw "Input missing: $inputFile" }
New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
$prefix = Join-Path $OutputDirectory "p$Rank"
if (Test-Path -LiteralPath "$prefix.index.csv") { throw 'Choose a new output directory to preserve previous results' }
$role = if ($Rank -eq 0) { 'p0' } else { 'worker' }
$device = if ($Rank -lt 3) { 'device1' } else { 'device2' }
$arguments = @($role, '--ip', $DeviceIP, '--membership-port', (7400+10*$Rank),
    '--data-port', (7401+10*$Rank), '--expect-rank', $Rank, '--keys', $Keys,
    '--input', $inputFile, '--output', $prefix, '--device', $device)
if ($Rank -gt 0) { $arguments += @('--bootstrap', "${CoordinatorIP}:7400") }
& $Executable @arguments 2>&1 | Tee-Object -FilePath "$prefix.log"
if ($LASTEXITCODE -ne 0) { throw "Indexing process $Rank failed (exit $LASTEXITCODE); stop the other processes" }
