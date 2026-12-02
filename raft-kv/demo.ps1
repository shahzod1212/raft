param(
    [ValidateSet("RAFT", "RAFT-DA", "ALO")][string]$Mode = "RAFT",
    [ValidateRange(0, 60000)][int]$ApplyDelayMs = 10
)
Set-Location $PSScriptRoot
$ports = 8081, 8082, 8083
$jar = "target/raft-kv-0.0.1-SNAPSHOT.jar"
$dataDir = Join-Path $PSScriptRoot "data"

function Show-Status {
    foreach ($p in $ports) {
        try {
            $s = Invoke-RestMethod "http://localhost:$p/raft/status" -TimeoutSec 1
            "{0}  port {1}  {2,-9}  term {3}  leader {4}  commit {5}  log {6}" -f $s.nodeId, $p, $s.role, $s.term, $s.leaderId, $s.commitIndex, $s.logSize
        } catch {
            "port $p  OFFLINE"
        }
    }
}

function Show-Store {
    foreach ($p in $ports) {
        try {
            $s = Invoke-RestMethod "http://localhost:$p/raft/store" -TimeoutSec 1
            "{0}  commit {1}  data {2}" -f $s.nodeId, $s.commitIndex, ($s.data | ConvertTo-Json -Compress)
        } catch {
            "port $p  OFFLINE"
        }
    }
}

function Show-Disk {
    foreach ($p in $ports) {
        $id = "node" + ($p - 8080)
        $log = Join-Path $dataDir "$id\log.dat"
        $meta = Join-Path $dataDir "$id\meta.json"
        if (Test-Path $log) {
            $lines = (Get-Content $log | Measure-Object -Line).Lines
            $m = Get-Content $meta -Raw
            "{0}  log.dat {1} entries  meta {2}" -f $id, $lines, $m.Trim()
        } else {
            "$id  no data on disk"
        }
    }
}

function Get-LeaderPort {
    foreach ($p in $ports) {
        try {
            $s = Invoke-RestMethod "http://localhost:$p/raft/status" -TimeoutSec 1
            if ($s.role -eq "LEADER") { return $p }
        } catch {}
    }
    return $null
}

function Put-Key($port, $key, $value) {
    curl.exe -s -L -X PUT "http://localhost:$port/kv/${key}?value=$value"
    ""
}

function Get-Key($port, $key) {
    curl.exe -s -L "http://localhost:$port/kv/$key"
    ""
}

function Stop-Node($port) {
    $conn = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
    if ($conn) { Stop-Process -Id $conn.OwningProcess -Force }
}

function Start-Node($port) {
    & "$PSScriptRoot\restart-node.ps1" -Id ($port - 8080) -Count $ports.Count -Mode $Mode -ApplyDelayMs $ApplyDelayMs
}

function Wait-Step($message) {
    Read-Host "`n>> $message (press Enter)" | Out-Null
}

Write-Host "`n=== 1. Cluster state ===" -ForegroundColor Cyan
Show-Status
$leader = Get-LeaderPort
$follower = $ports | Where-Object { $_ -ne $leader } | Select-Object -First 1

Wait-Step "Write through a FOLLOWER (port $follower), first without following the redirect"
curl.exe -i -s -X PUT "http://localhost:$follower/kv/name?value=ali"
""

Wait-Step "Now follow the redirect and write three keys"
Put-Key $follower "name" "ali"
Put-Key $follower "city" "almaty"
Put-Key $follower "course" "css416"

Wait-Step "Show the data stored on every node"
Show-Store

Wait-Step "Show what each node saved on disk"
Show-Disk

Wait-Step "Read a key through every node"
foreach ($p in $ports) { Get-Key $p "city" }

Wait-Step "KILL THE LEADER (port $leader)"
$sw = [Diagnostics.Stopwatch]::StartNew()
Stop-Node $leader
do {
    Start-Sleep -Milliseconds 100
    $newLeader = Get-LeaderPort
} while (-not $newLeader -and $sw.Elapsed.TotalSeconds -lt 20)
Write-Host ("New leader on port {0} after {1:N2} seconds" -f $newLeader, $sw.Elapsed.TotalSeconds) -ForegroundColor Yellow
Start-Sleep -Seconds 1
Show-Status

$alive = $ports | Where-Object { $_ -ne $leader }
$entry = $alive | Select-Object -First 1

Wait-Step "Old data is still readable, and the cluster accepts new writes"
Get-Key $entry "name"
Get-Key $entry "city"
Put-Key $entry "after" "failover"
Show-Store

Wait-Step "Restart the dead node (port $leader), it reloads its log from disk"
Start-Node $leader
Start-Sleep -Seconds 10
Show-Status
Show-Store
Show-Disk

Write-Host "`nDemo finished" -ForegroundColor Green