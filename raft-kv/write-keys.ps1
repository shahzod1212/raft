param([int]$Count = 200, [int]$ValueSize = 1024, [int]$Port = 8081)
$value = "x" * $ValueSize
$sw = [Diagnostics.Stopwatch]::StartNew()
$ok = 0
for ($i = 1; $i -le $Count; $i++) {
    $code = curl.exe -s -L -o NUL -w "%{http_code}" -X PUT "http://localhost:$Port/kv/key${i}?value=$value"
    if ($code -eq "200") { $ok++ }
}
$sw.Stop()
"{0} of {1} writes succeeded in {2:N1} s ({3:N1} writes/s)" -f $ok, $Count, $sw.Elapsed.TotalSeconds, ($ok / $sw.Elapsed.TotalSeconds)