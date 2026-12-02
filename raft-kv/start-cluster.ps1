param(
    [int]$Count = 3,
    [ValidateSet("RAFT", "RAFT-DA", "ALO")][string]$Mode = "ALO",
    [ValidateSet("rocksdb", "file", "memory")][string]$StateStore = "rocksdb",
    [int]$SnapshotThreshold = 0,
    [ValidateRange(0, 60000)][int]$ApplyDelayMs = 10,
    [int]$ElectionMin = 150,
    [int]$ElectionMax = 300,
    [int]$Heartbeat = 50,
    [switch]$Reset
)
if ($Mode -eq "RAFT-DA" -and $ApplyDelayMs -le 0) {
    throw "ApplyDelayMs must be greater than zero in RAFT-DA mode."
}
Set-Location $PSScriptRoot
$dataDir = Join-Path $PSScriptRoot "data"
if ($Reset -and (Test-Path $dataDir)) {
    Remove-Item $dataDir -Recurse -Force
}
$serCount = [int][math]::Floor(($Count + 1) / 2)
$all = @()
for ($i = 1; $i -le $Count; $i++) {
    $role = if ($i -le $serCount) { "SER" } else { "LOR" }
    $all += @{ id = "node$i"; port = 8080 + $i; role = $role }
}
foreach ($n in $all) {
    $peers = ($all | Where-Object { $_.id -ne $n.id } | ForEach-Object { "{0}=http://localhost:{1}={2}" -f $_.id, $_.port, $_.role }) -join ","
    $cmd = "`$env:PORT=$($n.port); `$env:NODE_ID='$($n.id)'; `$env:ROLE='$($n.role)'; `$env:MODE='$Mode'; `$env:STATE_STORE='$StateStore'; `$env:SNAPSHOT_THRESHOLD=$SnapshotThreshold; `$env:APPLY_DELAY=$ApplyDelayMs; `$env:PEERS='$peers'; `$env:DATA_DIR='$dataDir'; `$env:ELECTION_MIN=$ElectionMin; `$env:ELECTION_MAX=$ElectionMax; `$env:HEARTBEAT=$Heartbeat; java -jar target/raft-kv-0.0.1-SNAPSHOT.jar"
    Start-Process powershell -WorkingDirectory $PSScriptRoot -ArgumentList "-NoExit", "-Command", $cmd
}
Write-Host ("Started {0} nodes in {1} mode ({2} store, snapshot threshold {3}, apply delay {4} ms): SERs = {5}, LORs = {6}" -f $Count, $Mode, $StateStore, $SnapshotThreshold, $ApplyDelayMs, $serCount, ($Count - $serCount))