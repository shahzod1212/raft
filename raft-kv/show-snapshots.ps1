param([int[]]$Ports = @(8081, 8082, 8083, 8084, 8085))
$rows = @()
foreach ($p in $Ports) {
    try {
        $s = Invoke-RestMethod "http://localhost:$p/raft/snapshot/info" -TimeoutSec 2
        $rows += [pscustomobject]@{
            Node = $s.nodeId
            Role = $s.nodeRole
            State = $s.state
            SnapIdx = $s.snapshotIndex
            SnapTerm = $s.snapshotTerm
            SnapKeys = $s.snapshotKeys
            SnapKB = [math]::Round($s.snapshotBytes / 1KB, 1)
            LogFirst = $s.firstLogIndex
            LogLast = $s.lastIndex
            LogEntries = $s.logEntries
            Created = $s.snapshotsCreated
            Installed = $s.snapshotsInstalled
        }
    } catch {
        Write-Host "port $p not reachable: $($_.Exception.Message)"
    }
}
$rows | Format-Table -AutoSize