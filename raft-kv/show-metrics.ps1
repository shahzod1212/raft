param([int[]]$Ports = @(8081, 8082, 8083, 8084, 8085))
$rows = @()
foreach ($p in $Ports) {
    try {
        $m = Invoke-RestMethod "http://localhost:$p/raft/metrics" -TimeoutSec 2
        $rows += [pscustomobject]@{
            Node = $m.nodeId
            Role = $m.nodeRole
            Store = $m.stateStore
            LogKB = [math]::Round($m.logSizeOnDisk / 1KB, 1)
            StateKB = [math]::Round($m.stateSizeOnDisk / 1KB, 1)
            SnapKB = [math]::Round($m.snapshotSizeOnDisk / 1KB, 1)
            TotalKB = [math]::Round(($m.logSizeOnDisk + $m.stateSizeOnDisk + $m.snapshotSizeOnDisk) / 1KB, 1)
            StateWrittenKB = [math]::Round($m.stateBytesWritten / 1KB, 1)
            Applied = $m.applyCount
            ApplyMs = $m.applyMillis
            RaftSentKB = [math]::Round($m.raftPayloadBytesSent / 1KB, 1)
            RaftReceivedKB = [math]::Round($m.raftPayloadBytesReceived / 1KB, 1)
            ReadP95Ms = [math]::Round($m.readLatencyP95Millis, 2)
            WriteP95Ms = [math]::Round($m.writeLatencyP95Millis, 2)
            ProcessCpuPct = if ($m.processCpuLoad -ge 0) { [math]::Round($m.processCpuLoad * 100, 1) } else { $null }
            SystemCpuPct = if ($m.systemCpuLoad -ge 0) { [math]::Round($m.systemCpuLoad * 100, 1) } else { $null }
            ReadCpuMs = [math]::Round($m.readCpuNanos / 1e6, 1)
            WriteCpuMs = [math]::Round($m.writeCpuNanos / 1e6, 1)
            ApplyCpuMs = [math]::Round($m.applyCpuNanos / 1e6, 1)
        }
    } catch {
        Write-Host "port $p not reachable: $($_.Exception.Message)"
    }
}
$rows | Format-Table -AutoSize
"TOTAL on disk {0} KB   state written {1} KB" -f (($rows | Measure-Object TotalKB -Sum).Sum), (($rows | Measure-Object StateWrittenKB -Sum).Sum)