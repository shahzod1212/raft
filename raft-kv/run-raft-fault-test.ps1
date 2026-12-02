param(
    [ValidateRange(1, 10000)][int]$OperationsPerPhase = 100,
    [ValidateRange(10, 120)][int]$StartupTimeoutSeconds = 60,
    [ValidateRange(1, 60)][int]$RetryTimeoutSeconds = 15,
    [string]$OutputRoot = (Join-Path $PSScriptRoot "results")
)

$projectName = "raftkv-fault-" + [guid]::NewGuid().ToString("N").Substring(0, 8)
$profile = "three-node"
$ports = @(8081, 8082, 8083)
$outputDirectory = Join-Path $OutputRoot ("fault-tolerance-" + (Get-Date -Format "yyyyMMdd-HHmmss"))
$observationsPath = Join-Path $outputDirectory "fault-observations.csv"
$eventsPath = Join-Path $outputDirectory "fault-events.csv"
$environmentNames = @("MODE", "APPLY_DELAY_MS", "NODE_CPUS", "NODE_MEMORY", "STATE_STORE", "COMPOSE_PROJECT_NAME")
$savedEnvironment = @{}
$observations = [System.Collections.Generic.List[object]]::new()
$events = [System.Collections.Generic.List[object]]::new()
$writtenKeys = [System.Collections.Generic.List[object]]::new()
$experimentClock = [Diagnostics.Stopwatch]::StartNew()
$composeStarted = $false

New-Item -ItemType Directory -Path $outputDirectory -Force | Out-Null
foreach ($name in $environmentNames) {
    $item = Get-Item ("Env:" + $name) -ErrorAction SilentlyContinue
    if ($item) {
        $savedEnvironment[$name] = $item.Value
    }
}
$env:MODE = "RAFT"
$env:APPLY_DELAY_MS = "10"
$env:NODE_CPUS = "1.0"
$env:NODE_MEMORY = "512M"
$env:STATE_STORE = "rocksdb"
$env:COMPOSE_PROJECT_NAME = $projectName

function Get-ClusterStatus {
    $results = @()
    foreach ($port in $ports) {
        try {
            $status = Invoke-RestMethod "http://localhost:$port/raft/status" -TimeoutSec 2
            $results += [pscustomobject]@{ Port = $port; Status = $status }
        } catch {
        }
    }
    return $results
}

function Wait-ForLeader([int]$TimeoutMs) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $previousLeader = $null
    $stablePolls = 0
    while ($timer.ElapsedMilliseconds -lt $TimeoutMs) {
        $leaders = @(Get-ClusterStatus | Where-Object { $_.Status.role -eq "LEADER" })
        if ($leaders.Count -eq 1) {
            $leader = $leaders[0]
            if ($leader.Status.nodeId -eq $previousLeader) {
                $stablePolls++
            } else {
                $previousLeader = $leader.Status.nodeId
                $stablePolls = 1
            }
            if ($stablePolls -ge 2) {
                return $leader
            }
        } else {
            $previousLeader = $null
            $stablePolls = 0
        }
        Start-Sleep -Milliseconds 200
    }
    throw "A stable leader was not elected within $TimeoutMs ms."
}

function Wait-ForNodeCatchup([int]$Port, [int]$TimeoutMs) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.ElapsedMilliseconds -lt $TimeoutMs) {
        try {
            $leader = Wait-ForLeader 3000
            $node = Invoke-RestMethod "http://localhost:$Port/raft/status" -TimeoutSec 2
            if (
                $node.role -eq "FOLLOWER" -and
                $node.term -ge $leader.Status.term -and
                $node.logSize -ge $leader.Status.commitIndex -and
                $node.commitIndex -ge $leader.Status.commitIndex -and
                ($node.nodeRole -eq "LOR" -or $node.lastApplied -ge $leader.Status.lastApplied)
            ) {
                return
            }
        } catch {
        }
        Start-Sleep -Milliseconds 250
    }
    throw "Node on port $Port did not rejoin and catch up within $TimeoutMs ms."
}

function Add-Event([string]$Name, [string]$Detail, [double]$RecoveryMs = 0) {
    $events.Add([pscustomobject]@{
        Event = $Name
        ElapsedMs = $experimentClock.Elapsed.TotalMilliseconds.ToString([Globalization.CultureInfo]::InvariantCulture)
        RecoveryMs = $RecoveryMs.ToString([Globalization.CultureInfo]::InvariantCulture)
        Detail = $Detail
    })
}

function Invoke-WritePhase(
    [string]$Phase,
    [int]$Port,
    [int]$Count,
    [bool]$RetryUntilSuccess,
    [int]$SequenceOffset = 0
) {
    for ($offset = 1; $offset -le $Count; $offset++) {
        $index = $SequenceOffset + $offset
        $key = "fault-$Phase-$index"
        $uri = "http://localhost:$Port/kv/$key`?value=raft-fault"
        $timer = [Diagnostics.Stopwatch]::StartNew()
        $attempts = 0
        $succeeded = $false
        $lastError = ""
        do {
            $attempts++
            try {
                $null = Invoke-RestMethod -Method Put -Uri $uri -TimeoutSec 2 -MaximumRedirection 5
                $succeeded = $true
                $lastError = ""
                break
            } catch {
                $lastError = $_.Exception.GetType().Name
            }
            if ($RetryUntilSuccess -and $timer.Elapsed.TotalSeconds -lt $RetryTimeoutSeconds) {
                Start-Sleep -Milliseconds 100
            } else {
                break
            }
        } while ($true)
        $timer.Stop()
        $observations.Add([pscustomobject]@{
            Phase = $Phase
            Kind = "write"
            Sequence = $index
            ElapsedMs = $experimentClock.Elapsed.TotalMilliseconds.ToString([Globalization.CultureInfo]::InvariantCulture)
            LatencyMs = $timer.Elapsed.TotalMilliseconds.ToString([Globalization.CultureInfo]::InvariantCulture)
            Attempts = $attempts
            Succeeded = [int]$succeeded
            Error = $lastError
        })
        if (-not $succeeded) {
            throw "Write $index in phase '$Phase' failed after $attempts attempts ($lastError)."
        }
        $writtenKeys.Add([pscustomobject]@{ Key = $key; Value = "raft-fault" })
    }
}

function Invoke-ExpectedNoQuorumResponse([string]$Method, [string]$Uri, [string]$Label) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $statusCode = 0
    try {
        $response = Invoke-WebRequest -Method $Method -Uri $Uri -TimeoutSec 10 -MaximumRedirection 0
        $statusCode = [int]$response.StatusCode
    } catch {
        $response = $_.Exception.Response
        if ($response -and $response.StatusCode) {
            $statusCode = [int]$response.StatusCode
        } else {
            throw "The $Label check failed without an HTTP response: $($_.Exception.Message)"
        }
    } finally {
        $timer.Stop()
    }
    if ($statusCode -ne 503) {
        throw "The $Label check expected HTTP 503 without a quorum but received HTTP $statusCode."
    }
    return $timer.Elapsed.TotalMilliseconds
}

function Verify-WrittenData([int]$Port) {
    foreach ($item in $writtenKeys) {
        $uri = "http://localhost:$Port/kv/$($item.Key)"
        $result = Invoke-RestMethod -Uri $uri -TimeoutSec 10 -MaximumRedirection 0
        if (-not $result.found -or $result.value -ne $item.Value) {
            throw "Data verification failed for key '$($item.Key)'."
        }
    }
    Add-Event "data-integrity-verified" "Read back $($writtenKeys.Count) acknowledged writes after recovery"
}

function Add-LeaderProbe([int]$Sequence, [string]$Result, [double]$LatencyMs) {
    $observations.Add([pscustomobject]@{
        Phase = "leader-failover"
        Kind = "leader-probe"
        Sequence = $Sequence
        ElapsedMs = $experimentClock.Elapsed.TotalMilliseconds.ToString([Globalization.CultureInfo]::InvariantCulture)
        LatencyMs = $LatencyMs.ToString([Globalization.CultureInfo]::InvariantCulture)
        Attempts = 1
        Succeeded = 0
        Error = $Result
    })
}

try {
    $composeUp = @("compose", "-p", $projectName, "--profile", $profile, "up", "-d", "--build")
    $composeStarted = $true
    & docker @composeUp *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose could not start the isolated RAFT cluster."
    }
    $leader = Wait-ForLeader ($StartupTimeoutSeconds * 1000)
    Write-Host "Baseline: 3-node RAFT cluster ready; leader is $($leader.Status.nodeId)."
    Invoke-WritePhase "baseline" $leader.Port $OperationsPerPhase $true

    $statuses = @(Get-ClusterStatus)
    $follower = $statuses | Where-Object {
        $_.Status.nodeRole -eq "SER" -and $_.Status.role -eq "FOLLOWER"
    } | Select-Object -First 1
    if (-not $follower) {
        throw "Could not identify a live state-machine follower for the fault test."
    }
    $followerService = "$($follower.Status.nodeId)-three"
    & docker compose -p $projectName --profile $profile kill -s SIGKILL $followerService *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Could not stop follower service $followerService."
    }
    Add-Event "follower-killed" "SIGKILL $followerService"
    Write-Host "Follower unavailable: measuring writes with one node down."
    Invoke-WritePhase "follower-down" $leader.Port $OperationsPerPhase $true

    & docker compose -p $projectName --profile $profile start $followerService *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Could not restart follower service $followerService."
    }
    Wait-ForNodeCatchup $follower.Port ($StartupTimeoutSeconds * 1000)
    Add-Event "follower-rejoined" "$followerService caught up"
    $leader = Wait-ForLeader 10000
    Invoke-WritePhase "follower-recovered" $leader.Port $OperationsPerPhase $true

    $oldLeader = $leader
    $leaderService = "$($oldLeader.Status.nodeId)-three"
    & docker compose -p $projectName --profile $profile kill -s SIGKILL $leaderService *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Could not stop leader service $leaderService."
    }
    $leaderFailureClock = [Diagnostics.Stopwatch]::StartNew()
    Add-Event "leader-killed" "SIGKILL $leaderService"
    Write-Host "Leader unavailable: probing for a replacement and recording election unavailability."
    $replacementLeader = $null
    $lastLeaderId = $null
    $stableLeaderPolls = 0
    $probeCount = 0
    while ($leaderFailureClock.Elapsed.TotalSeconds -lt $RetryTimeoutSeconds) {
        $probeTimer = [Diagnostics.Stopwatch]::StartNew()
        $currentLeaders = @(Get-ClusterStatus | Where-Object { $_.Status.role -eq "LEADER" })
        $probeTimer.Stop()
        if ($currentLeaders.Count -eq 1 -and $currentLeaders[0].Status.nodeId -ne $oldLeader.Status.nodeId) {
            $candidate = $currentLeaders[0]
            if ($candidate.Status.nodeId -eq $lastLeaderId) {
                $stableLeaderPolls++
            } else {
                $lastLeaderId = $candidate.Status.nodeId
                $stableLeaderPolls = 1
            }
            if ($stableLeaderPolls -ge 2) {
                $replacementLeader = $candidate
                break
            }
            $probeResult = "LEADER_UNCONFIRMED"
        } else {
            $lastLeaderId = $null
            $stableLeaderPolls = 0
            $probeResult = if ($currentLeaders.Count -gt 1) { "MULTIPLE_LEADERS" } else { "NO_LEADER" }
        }
        $probeCount++
        Add-LeaderProbe $probeCount $probeResult $probeTimer.Elapsed.TotalMilliseconds
        Start-Sleep -Milliseconds 200
    }
    if (-not $replacementLeader) {
        throw "No stable replacement leader was available within $RetryTimeoutSeconds seconds."
    }
    Invoke-WritePhase "leader-failover" $replacementLeader.Port 1 $true $probeCount
    $leaderFailureClock.Stop()
    $recoveryMs = $leaderFailureClock.Elapsed.TotalMilliseconds
    Add-Event "leader-recovered" "First write succeeded through the replacement leader" $recoveryMs
    if ($OperationsPerPhase -gt 1) {
        Invoke-WritePhase "leader-failover" $replacementLeader.Port ($OperationsPerPhase - 1) $true ($probeCount + 1)
    }
    $leader = $replacementLeader

    & docker compose -p $projectName --profile $profile start $leaderService *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Could not restart former leader service $leaderService."
    }
    Wait-ForNodeCatchup $oldLeader.Port ($StartupTimeoutSeconds * 1000)
    Add-Event "leader-rejoined" "$leaderService caught up as a follower"
    $leader = Wait-ForLeader 10000
    Invoke-WritePhase "cluster-recovered" $leader.Port $OperationsPerPhase $true

    Verify-WrittenData $leader.Port

    $followers = @(Get-ClusterStatus | Where-Object { $_.Status.nodeId -ne $leader.Status.nodeId })
    if ($followers.Count -ne 2) {
        throw "Expected two reachable followers before quorum-loss testing."
    }
    foreach ($followerNode in $followers) {
        $service = "$($followerNode.Status.nodeId)-three"
        & docker compose -p $projectName --profile $profile kill -s SIGKILL $service *> $null
        if ($LASTEXITCODE -ne 0) {
            throw "Could not stop node $service for the quorum-loss test."
        }
        Add-Event "quorum-node-stopped" "SIGKILL $service"
    }
    Add-Event "quorum-lost" "Two of three nodes unavailable"
    Write-Host "Quorum unavailable: verifying writes and safe reads return HTTP 503."
    $rejectedWriteMs = Invoke-ExpectedNoQuorumResponse "Put" `
        "http://localhost:$($leader.Port)/kv/quorum-loss-probe?value=must-not-be-acknowledged" "write"
    Add-Event "no-quorum-write-rejected" "HTTP 503 as expected in $([math]::Round($rejectedWriteMs, 1)) ms"
    $rejectedReadMs = Invoke-ExpectedNoQuorumResponse "Get" `
        "http://localhost:$($leader.Port)/kv/fault-baseline-1" "safe read"
    Add-Event "no-quorum-read-rejected" "HTTP 503 as expected in $([math]::Round($rejectedReadMs, 1)) ms"

    foreach ($followerNode in $followers) {
        $service = "$($followerNode.Status.nodeId)-three"
        & docker compose -p $projectName --profile $profile start $service *> $null
        if ($LASTEXITCODE -ne 0) {
            throw "Could not restart node $service after quorum-loss testing."
        }
    }
    foreach ($followerNode in $followers) {
        Wait-ForNodeCatchup $followerNode.Port ($StartupTimeoutSeconds * 1000)
    }
    Add-Event "quorum-restored" "Two of three nodes rejoined and caught up"
    $leader = Wait-ForLeader 10000
    Verify-WrittenData $leader.Port

    $nodes = @(Get-ClusterStatus)
    if ($nodes.Count -ne 3) {
        throw "Expected all three nodes to be available before the full-cluster restart."
    }
    Add-Event "cluster-crash-start" "Beginning simultaneous crash-stop durability check"
    foreach ($node in $nodes) {
        $service = "$($node.Status.nodeId)-three"
        & docker compose -p $projectName --profile $profile kill -s SIGKILL $service *> $null
        if ($LASTEXITCODE -ne 0) {
            throw "Could not stop node $service for the full-cluster restart."
        }
    }
    Add-Event "cluster-crash-stopped" "All three nodes stopped; persistent volumes retained"
    & docker compose -p $projectName --profile $profile start node1-three node2-three node3-three *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Could not restart the full cluster after crash-stop."
    }
    $leader = Wait-ForLeader ($StartupTimeoutSeconds * 1000)
    Add-Event "cluster-restarted" "Stable leader $($leader.Status.nodeId) elected"
    Verify-WrittenData $leader.Port

    $observations | Export-Csv -Path $observationsPath -NoTypeInformation
    $events | Export-Csv -Path $eventsPath -NoTypeInformation
    $plotter = Join-Path $PSScriptRoot "plot-fault-tolerance.py"
    $python = Get-Command python -ErrorAction SilentlyContinue
    if (-not $python) {
        throw "Python 3 is required to generate the fault-tolerance graph."
    }
    & $python.Source $plotter --observations $observationsPath --events $eventsPath --output-directory $outputDirectory
    if ($LASTEXITCODE -ne 0) {
        throw "Measurements were saved, but fault-tolerance graph generation failed."
    }
    Write-Host "Fault-tolerance results saved to $outputDirectory"
} finally {
    if ($composeStarted) {
        & docker compose -p $projectName --profile $profile down --volumes --remove-orphans *> $null
        if ($LASTEXITCODE -ne 0) {
            Write-Error "Docker cleanup failed for isolated project $projectName."
        }
    }
    foreach ($name in $environmentNames) {
        if ($savedEnvironment.ContainsKey($name)) {
            Set-Item ("Env:" + $name) $savedEnvironment[$name]
        } else {
            Remove-Item ("Env:" + $name) -ErrorAction SilentlyContinue
        }
    }
}
