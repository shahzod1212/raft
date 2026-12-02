Set-Location $PSScriptRoot
& "$PSScriptRoot\stop-cluster.ps1"
Start-Sleep -Seconds 1
$dataDir = Join-Path $PSScriptRoot "data"
if (Test-Path $dataDir) {
    Remove-Item $dataDir -Recurse -Force
}
Write-Host "Data deleted"