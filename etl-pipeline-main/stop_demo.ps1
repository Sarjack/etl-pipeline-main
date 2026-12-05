<#
.SYNOPSIS
    Stop the demo API and Dagster. MySQL keeps running unless -IncludeMySQL is
    given, because other XAMPP projects may use it.

.EXAMPLE
    .\stop_demo.ps1                # stop the API and Dagster
    .\stop_demo.ps1 -IncludeMySQL  # also stop MySQL
#>
param(
    [switch]$IncludeMySQL,
    [string]$XamppPath = "C:\xampp",
    [int]$ApiPort = 8000,
    [int]$DagsterPort = 3000
)

$ErrorActionPreference = "Stop"

$apiPids = (Get-NetTCPConnection -LocalPort $ApiPort -State Listen -ErrorAction SilentlyContinue).OwningProcess |
    Select-Object -Unique
if ($apiPids) {
    foreach ($id in $apiPids) { Stop-Process -Id $id -Force -Confirm:$false }
    Write-Host "API         stopped"
} else {
    Write-Host "API         not running"
}

# Dagster: stop the process tree started by start_demo.ps1 (webserver, daemon, code server)
$pidFile = Join-Path $PSScriptRoot "logs\dagster.pid"
$stopped = $false
if (Test-Path $pidFile) {
    $dagsterPid = (Get-Content $pidFile -Raw).Trim()
    if ($dagsterPid -and (Get-Process -Id $dagsterPid -ErrorAction SilentlyContinue)) {
        & taskkill.exe /PID $dagsterPid /T /F | Out-Null
        $stopped = $true
    }
    Remove-Item $pidFile -Force
}
# Anything still listening on the Dagster port (e.g. started by hand)
$dagsterPids = (Get-NetTCPConnection -LocalPort $DagsterPort -State Listen -ErrorAction SilentlyContinue).OwningProcess |
    Select-Object -Unique
foreach ($id in $dagsterPids) {
    & taskkill.exe /PID $id /T /F | Out-Null
    $stopped = $true
}
if ($stopped) { Write-Host "Dagster     stopped" } else { Write-Host "Dagster     not running" }

if ($IncludeMySQL) {
    if (Get-NetTCPConnection -LocalPort 3306 -State Listen -ErrorAction SilentlyContinue) {
        # Read credentials from .env if present (XAMPP default: root, no password)
        $user = "root"; $password = ""
        $envFile = Join-Path $PSScriptRoot ".env"
        if (Test-Path $envFile) {
            foreach ($line in Get-Content $envFile) {
                if ($line -match '^\s*DB_USER\s*=\s*(.*)$') { $user = $Matches[1].Trim() }
                if ($line -match '^\s*DB_PASSWORD\s*=\s*(.*)$') { $password = $Matches[1].Trim() }
            }
        }
        $mysqladmin = Join-Path $XamppPath "mysql\bin\mysqladmin.exe"
        $adminArgs = @("-u", $user)
        if ($password) { $adminArgs += "--password=$password" }
        & $mysqladmin @adminArgs shutdown
        Write-Host "MySQL       stopped"
    } else {
        Write-Host "MySQL       not running"
    }
}
