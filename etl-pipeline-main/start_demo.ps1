<#
.SYNOPSIS
    Start everything the local demo needs: MySQL (XAMPP), the API and the dashboard.

.EXAMPLE
    .\start_demo.ps1            # start (keeps current data)
    .\start_demo.ps1 -Reset     # start with a fresh 90-day history
    .\start_demo.ps1 -NoBrowser # do not open the dashboard
#>
param(
    [switch]$Reset,
    [switch]$NoBrowser,
    [string]$XamppPath = "C:\xampp",
    [int]$ApiPort = 8000
)

$ErrorActionPreference = "Stop"
$root = $PSScriptRoot
$python = Join-Path $root "venv\Scripts\python.exe"
$logs = Join-Path $root "logs"

function Test-Port([int]$Port) {
    [bool](Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)
}

function Wait-Until([scriptblock]$Condition, [string]$What, [int]$Seconds = 30) {
    for ($i = 0; $i -lt $Seconds; $i++) {
        if (& $Condition) { return }
        Start-Sleep -Seconds 1
    }
    throw "Timed out after $Seconds s waiting for $What"
}

function Test-MySqlReady {
    # The port opens slightly before the server accepts queries, so run one.
    # Credentials come from .env if present (XAMPP default: root, no password).
    $user = "root"; $password = ""
    $envFile = Join-Path $root ".env"
    if (Test-Path $envFile) {
        foreach ($line in Get-Content $envFile) {
            if ($line -match '^\s*DB_USER\s*=\s*(.*)$') { $user = $Matches[1].Trim() }
            if ($line -match '^\s*DB_PASSWORD\s*=\s*(.*)$') { $password = $Matches[1].Trim() }
        }
    }
    $mysql = Join-Path $XamppPath "mysql\bin\mysql.exe"
    $mysqlArgs = @("-u", $user, "-N", "-e", "SELECT 1")
    if ($password) { $mysqlArgs += "--password=$password" }
    & $mysql @mysqlArgs 2>$null | Out-Null
    return $LASTEXITCODE -eq 0
}

if (-not (Test-Path $python)) {
    throw "Virtual environment not found at $python. Create it with: python -m venv venv; venv\Scripts\pip install -r requirements.txt"
}
New-Item -ItemType Directory -Force $logs | Out-Null

# 1. MySQL
if (Test-Port 3306) {
    Write-Host "MySQL       already running"
} else {
    $mysqld = Join-Path $XamppPath "mysql\bin\mysqld.exe"
    $myIni = Join-Path $XamppPath "mysql\bin\my.ini"
    if (-not (Test-Path $mysqld)) { throw "mysqld.exe not found at $mysqld. Pass -XamppPath." }
    Start-Process -FilePath $mysqld -ArgumentList "--defaults-file=`"$myIni`"", "--standalone" -WindowStyle Hidden
    Write-Host "MySQL       starting..."
}
Wait-Until { Test-MySqlReady } "MySQL to accept queries"
Write-Host "MySQL       ready"

# 2. Optional fresh data
if ($Reset) {
    Write-Host "Resetting demo data..."
    Push-Location $root
    try {
        & $python main.py demo-reset --yes | Where-Object { $_ -notmatch '^\{' }
        if ($LASTEXITCODE -ne 0) { throw "demo-reset failed" }
    } finally { Pop-Location }
}

# 3. API + dashboard
# 127.0.0.1, not localhost: Windows PowerShell tries IPv6 (::1) first, and the
# API listens on IPv4 only, so "localhost" requests stall ~2 s per attempt
$apiUrl = "http://127.0.0.1:$ApiPort"
if (Test-Port $ApiPort) {
    Write-Host "API         already running on port $ApiPort"
} else {
    Start-Process -FilePath $python -ArgumentList "main.py", "api" -WorkingDirectory $root -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $logs "api.log") -RedirectStandardError (Join-Path $logs "api.err.log")
    Wait-Until {
        try { (Invoke-WebRequest "$apiUrl/health" -UseBasicParsing -TimeoutSec 2).StatusCode -eq 200 } catch { $false }
    } "the API at $apiUrl"
    Write-Host "API         started (logs in logs\api.log)"
}

$health = Invoke-RestMethod "$apiUrl/health"
Write-Host "Health      $($health.status), database $($health.database)"
Write-Host ""
Write-Host "Dashboard   $apiUrl/dashboard"
Write-Host "API docs    $apiUrl/docs"
Write-Host "Stop with   .\stop_demo.ps1"

if (-not $NoBrowser) { Start-Process "$apiUrl/dashboard" }
