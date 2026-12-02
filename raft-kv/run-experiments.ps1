param(
    [string[]]$Modes = @("RAFT", "RAFT-DA", "ALO"),
    [int[]]$NodeCounts = @(3, 5),
    [ValidateRange(1, 10000000)][int]$Operations = 1000,
    [int]$Repeats = 1,
    [ValidateRange(1, 100)][int]$Concurrency = 4,
    [ValidateRange(0, 60000)][int]$ApplyDelayMs = 10,
    [string]$NodeCpus = "1.0",
    [string]$NodeMemory = "512M",
    [ValidateSet("rocksdb", "file", "memory")][string]$StateStore = "rocksdb",
    [string]$OutputRoot = (Join-Path $PSScriptRoot "results"),
    [int]$StartupTimeoutSeconds = 90,
    [int]$Seed = 1
)

$validModes = @("RAFT", "RAFT-DA", "ALO")
if ($Modes | Where-Object { $_ -notin $validModes }) {
    throw "Modes must be selected from RAFT, RAFT-DA and ALO."
}
if ($NodeCounts | Where-Object { $_ -notin @(3, 5) }) {
    throw "NodeCounts can contain only 3 and/or 5."
}
if ($Repeats -lt 1) {
    throw "Repeats must be at least one."
}
if ([double]::Parse($NodeCpus, [Globalization.CultureInfo]::InvariantCulture) -le 0) {
    throw "NodeCpus must be greater than zero."
}
if ($ApplyDelayMs -le 0 -and $Modes -contains "RAFT-DA") {
    throw "ApplyDelayMs must be greater than zero when running RAFT-DA."
}

$docker = Get-Command docker -ErrorAction SilentlyContinue
if (-not $docker) {
    throw "Docker CLI is required to run experiments."
}
$plotter = Join-Path $PSScriptRoot "plot-experiments.py"
$loadGenerator = Join-Path $PSScriptRoot "load-generator.ps1"
$python = Get-Command python -ErrorAction SilentlyContinue
if (-not $python) {
    throw "Python 3 is required to generate experiment graphs."
}
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$outputDirectory = Join-Path $OutputRoot "experiment-$stamp"
New-Item -ItemType Directory -Path $outputDirectory -Force | Out-Null
$resultsPath = Join-Path $outputDirectory "results.csv"
$writePercents = @(50, 5)
$environmentNames = @("MODE", "APPLY_DELAY_MS", "NODE_CPUS", "NODE_MEMORY", "STATE_STORE", "COMPOSE_PROJECT_NAME")
$savedEnvironment = @{}
foreach ($name in $environmentNames) {
    $item = Get-Item ("Env:" + $name) -ErrorAction SilentlyContinue
    if ($item) {
        $savedEnvironment[$name] = $item.Value
    }
}

function Get-MetricsSnapshot([int]$BasePort, [int]$Count) {
    $snapshot = @()
    for ($index = 0; $index -lt $Count; $index++) {
        $port = $BasePort + $index
        $snapshot += Invoke-RestMethod "http://localhost:$port/raft/metrics" -TimeoutSec 5
    }
    return ,$snapshot
}

function Wait-ForLeader([int]$BasePort, [int]$Count, [int]$TimeoutSeconds) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt $TimeoutSeconds) {
        for ($index = 0; $index -lt $Count; $index++) {
            try {
                $status = Invoke-RestMethod "http://localhost:$($BasePort + $index)/raft/status" -TimeoutSec 2
                if ($status.role -eq "LEADER") {
                    return ($BasePort + $index)
                }
            } catch {
            }
        }
        Start-Sleep -Milliseconds 500
    }
    throw "No leader elected within $TimeoutSeconds seconds."
}

try {
    foreach ($mode in $Modes) {
        foreach ($count in $NodeCounts) {
            foreach ($trial in 1..$Repeats) {
                foreach ($writePercent in $writePercents) {
                    $profile = if ($count -eq 3) { "three-node" } else { "five-node" }
                    $basePort = if ($count -eq 3) { 8081 } else { 8101 }
                    $projectName = "raftkv-" + $mode.ToLowerInvariant() + "-n" + $count +
                        "-t" + $trial + "-w" + $writePercent
                    $env:MODE = $mode
                    $env:APPLY_DELAY_MS = [string]$ApplyDelayMs
                    $env:NODE_CPUS = $NodeCpus
                    $env:NODE_MEMORY = $NodeMemory
                    $env:STATE_STORE = $StateStore
                    $env:COMPOSE_PROJECT_NAME = $projectName
                    $composeArgs = @("compose", "-p", $projectName, "--profile", $profile, "up", "-d", "--build")
                    Write-Host "Starting $mode, $count nodes, $writePercent% writes, trial $trial"
                    try {
                        & docker @composeArgs
                        if ($LASTEXITCODE -ne 0) {
                            throw "Docker Compose failed to start $projectName."
                        }

                        $leaderPort = Wait-ForLeader $basePort $count $StartupTimeoutSeconds
                        $before = Get-MetricsSnapshot $basePort $count
                        $loadCsv = Join-Path $outputDirectory "$mode-n$count-t$trial-w$writePercent-load.csv"
                        & $loadGenerator -BaseUrl "http://localhost:$leaderPort" `
                            -Operations $Operations -KeySpace 16000000000 -ValueSize 1024 `
                            -WritePercent @($writePercent) -Concurrency $Concurrency `
                            -Seed ($Seed + $trial + $count + $writePercent) -ResultCsvPath $loadCsv
                        $loadResult = Import-Csv $loadCsv | Select-Object -First 1
                        if (-not $loadResult -or [int]$loadResult.Failed -gt 0) {
                            throw "Load failed for $mode, $count nodes, $writePercent% writes."
                        }
                        $after = Get-MetricsSnapshot $basePort $count
                        $totalCpuNanos = 0.0
                        $totalPayloadBytes = 0L
                        $totalDiskBytes = 0L
                        for ($index = 0; $index -lt $count; $index++) {
                            $totalCpuNanos += [double]$after[$index].processCpuTimeNanos -
                                [double]$before[$index].processCpuTimeNanos
                            $totalPayloadBytes += ([long]$after[$index].raftPayloadBytesSent -
                                [long]$before[$index].raftPayloadBytesSent)
                            $totalPayloadBytes += ([long]$after[$index].raftPayloadBytesReceived -
                                [long]$before[$index].raftPayloadBytesReceived)
                            $totalDiskBytes += [long]$after[$index].logSizeOnDisk +
                                [long]$after[$index].stateSizeOnDisk +
                                [long]$after[$index].snapshotSizeOnDisk
                        }
                        $seconds = [double]$loadResult.Seconds
                        $cpuCapacity = [double]::Parse($NodeCpus, [Globalization.CultureInfo]::InvariantCulture) * $count
                        $cpuPercent = if ($seconds -gt 0 -and $cpuCapacity -gt 0) {
                            100.0 * $totalCpuNanos / ($seconds * 1000000000.0 * $cpuCapacity)
                        } else { 0.0 }
                        $row = [pscustomobject]@{
                            Mode = $mode
                            NodeCount = $count
                            Trial = $trial
                            WritePercent = $writePercent
                            ReadPercent = 100 - $writePercent
                            ApplyDelayMs = if ($mode -eq "RAFT-DA") { $ApplyDelayMs } else { 0 }
                            NodeCpus = $NodeCpus
                            NodeMemory = $NodeMemory
                            StateStore = $StateStore
                            Operations = [int]$loadResult.Operations
                            Succeeded = [int]$loadResult.Succeeded
                            Failed = [int]$loadResult.Failed
                            Writes = [int]$loadResult.Writes
                            Reads = [int]$loadResult.Reads
                            ReadMisses = [int]$loadResult.ReadMisses
                            Seconds = $seconds.ToString([Globalization.CultureInfo]::InvariantCulture)
                            OpsPerSecond = ([double]$loadResult.OpsPerSecond).ToString([Globalization.CultureInfo]::InvariantCulture)
                            P50Ms = ([double]$loadResult.P50Ms).ToString([Globalization.CultureInfo]::InvariantCulture)
                            P95Ms = ([double]$loadResult.P95Ms).ToString([Globalization.CultureInfo]::InvariantCulture)
                            P99Ms = ([double]$loadResult.P99Ms).ToString([Globalization.CultureInfo]::InvariantCulture)
                            ReadP95Ms = ([double]$loadResult.ReadP95Ms).ToString([Globalization.CultureInfo]::InvariantCulture)
                            WriteP95Ms = ([double]$loadResult.WriteP95Ms).ToString([Globalization.CultureInfo]::InvariantCulture)
                            AverageCpuPercent = ([math]::Round($cpuPercent, 3)).ToString([Globalization.CultureInfo]::InvariantCulture)
                            RaftPayloadIoBytes = $totalPayloadBytes
                            TotalDiskBytes = $totalDiskBytes
                        }
                        $row | Export-Csv -Path $resultsPath -NoTypeInformation -Append
                        Write-Host ("Measured {0} ops/s; read p95 {1} ms; write p95 {2} ms" -f
                            $row.OpsPerSecond, $row.ReadP95Ms, $row.WriteP95Ms)
                    } finally {
                        & docker compose -p $projectName --profile $profile down --volumes --remove-orphans
                        if ($LASTEXITCODE -ne 0) {
                            Write-Error "Docker Compose cleanup failed for $projectName."
                        }
                    }
                }
            }
        }
    }
} finally {
    foreach ($name in $environmentNames) {
        if ($savedEnvironment.ContainsKey($name)) {
            Set-Item ("Env:" + $name) $savedEnvironment[$name]
        } else {
            Remove-Item ("Env:" + $name) -ErrorAction SilentlyContinue
        }
    }
}

& $python.Source $plotter --input $resultsPath --output-directory $outputDirectory
if ($LASTEXITCODE -ne 0) {
    throw "Experiment data was saved to $resultsPath, but graph generation failed."
}
Write-Host "CSV and graphs saved to $outputDirectory"
