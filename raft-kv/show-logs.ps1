param([int[]]$Ports = @(8081, 8082, 8083, 8084, 8085))
$views = [ordered]@{}
foreach ($p in $Ports) {
    try {
        $views["$p"] = Invoke-RestMethod "http://localhost:$p/raft/log?from=1&limit=1000" -TimeoutSec 2
    } catch {
        Write-Host "port $p not reachable: $($_.Exception.Message)"
    }
}
if ($views.Count -eq 0) {
    Write-Host "No nodes reachable"
    return
}
Write-Host ""
foreach ($k in $views.Keys) {
    $v = $views[$k]
    "{0}  port {1}  {2,-9} {3}/{4}  term {5}  last {6}  commit {7}  applied {8}  snapshot@{9}" -f $v.nodeId, $k, $v.state, $v.nodeRole, $v.mode, $v.term, $v.lastIndex, $v.commitIndex, $v.lastApplied, $v.snapshotIndex
}
$max = ($views.Values | ForEach-Object { $_.lastIndex } | Measure-Object -Maximum).Maximum
Write-Host ""
$header = "{0,4} {1,4} {2,-7} {3,-22}" -f "idx", "term", "type", "key=value"
foreach ($k in $views.Keys) {
    $header += " {0,-6}" -f $views[$k].nodeId
}
Write-Host $header
for ($i = 1; $i -le $max; $i++) {
    $first = $null
    foreach ($k in $views.Keys) {
        $e = $views[$k].entries | Where-Object { $_.index -eq $i } | Select-Object -First 1
        if ($e -and -not $first) { $first = $e }
    }
    if (-not $first) { continue }
    $kv = ""
    if ($first.key) { $kv = "$($first.key)=$($first.value)" }
    $line = "{0,4} {1,4} {2,-7} {3,-22}" -f $i, $first.term, $first.type, $kv
    foreach ($k in $views.Keys) {
        $e = $views[$k].entries | Where-Object { $_.index -eq $i } | Select-Object -First 1
        if (-not $e) {
            if ($i -le $views[$k].snapshotIndex) { $cell = "S" } else { $cell = "." }
        }
        elseif ($e.committed -and $e.applied) { $cell = "C+A" }
        elseif ($e.committed) { $cell = "C" }
        else { $cell = "-" }
        $line += " {0,-6}" -f $cell
    }
    Write-Host $line
}
Write-Host ""
Write-Host "C+A = committed and applied, C = committed but not applied (log-only replica), - = stored, not yet committed, S = compacted into the snapshot, . = missing"
Write-Host "Rows are hidden when every node has already compacted them into its snapshot."