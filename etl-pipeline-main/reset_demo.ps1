<#
.SYNOPSIS
    Reset the demo to a known state: empty all tables, generate history with
    planted patterns and process it. MySQL must be running (.\start_demo.ps1).

.EXAMPLE
    .\reset_demo.ps1                     # 90 days, seed 42
    .\reset_demo.ps1 -Days 180 -Seed 7
#>
param(
    [int]$Days = 90,
    [int]$Seed = 42
)

$ErrorActionPreference = "Stop"
$python = Join-Path $PSScriptRoot "venv\Scripts\python.exe"

Push-Location $PSScriptRoot
try {
    & $python main.py demo-reset --yes --days $Days --seed $Seed | Where-Object { $_ -notmatch '^\{' }
    if ($LASTEXITCODE -ne 0) { throw "demo-reset failed" }
} finally {
    Pop-Location
}
