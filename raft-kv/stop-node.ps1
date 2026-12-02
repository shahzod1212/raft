param([Parameter(Mandatory = $true)][int]$Id)
$port = 8080 + $Id
$conn = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
if ($conn) {
    Stop-Process -Id $conn.OwningProcess -Force
    Write-Host "node$Id stopped"
} else {
    Write-Host "node$Id is not running"
}