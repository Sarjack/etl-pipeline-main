<#
.SYNOPSIS
    Stop the demo API. MySQL keeps running unless -IncludeMySQL is given,
    because other XAMPP projects may use it.

.EXAMPLE
    .\stop_demo.ps1                # stop the API
    .\stop_demo.ps1 -IncludeMySQL  # stop the API and MySQL
#>
param(
    [switch]$IncludeMySQL,
    [string]$XamppPath = "C:\xampp",
    [int]$ApiPort = 8000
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
