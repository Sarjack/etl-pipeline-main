<#
.SYNOPSIS
    Start everything the local demo needs: MySQL (XAMPP), the API and the dashboard.

.EXAMPLE
    .\start_demo.ps1               # start (keeps current data)
    .\start_demo.ps1 -Reset        # start with a fresh 90-day history
    .\start_demo.ps1 -WithDagster  # also start Dagster (schedules + run history)
    .\start_demo.ps1 -NoBrowser    # do not open the browser
#>
param(
    [switch]$Reset,
    [switch]$WithDagster,
    [switch]$NoBrowser,
    [string]$XamppPath = "C:\xampp",
    [int]$ApiPort = 8000,
    [int]$DagsterPort = 3000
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

# 4. Optional Dagster: schedules, asset graph and run history
$dagsterUrl = "http://127.0.0.1:$DagsterPort"
if ($WithDagster) {
    if (Test-Port $DagsterPort) {
        Write-Host "Dagster     already running on port $DagsterPort"
    } else {
        $dagster = Join-Path $root "venv\Scripts\dagster.exe"
        if (-not (Test-Path $dagster)) { throw "Dagster not installed: venv\Scripts\pip install -r requirements.txt" }
        # Run history and schedule state live in dagster_home (kept between restarts)
        $env:DAGSTER_HOME = Join-Path $root "dagster_home"
        $proc = Start-Process -FilePath $dagster -PassThru -WorkingDirectory $root -WindowStyle Hidden `
            -ArgumentList "dev", "-m", "src.orchestration.definitions", "-h", "127.0.0.1", "-p", "$DagsterPort" `
            -RedirectStandardOutput (Join-Path $logs "dagster.log") -RedirectStandardError (Join-Path $logs "dagster.err.log")
        # dagster dev starts child processes; stop_demo.ps1 stops the whole tree from this id
        Set-Content -Path (Join-Path $logs "dagster.pid") -Value $proc.Id
        Wait-Until {
            try { (Invoke-WebRequest "$dagsterUrl/server_info" -UseBasicParsing -TimeoutSec 2).StatusCode -eq 200 } catch { $false }
        } "Dagster at $dagsterUrl" 120
        Write-Host "Dagster     started (logs in logs\dagster.log)"
    }
    # The web page comes up even if the project code fails to load: ask Dagster
    $query = '{ workspaceOrError { ... on Workspace { locationEntries { name loadStatus ' +
             'locationOrLoadError { __typename ... on PythonError { message } } } } } }'
    $body = @{ query = $query } | ConvertTo-Json
    $entry = $null
    Wait-Until {
        $resp = Invoke-RestMethod "$dagsterUrl/graphql" -Method Post -ContentType "application/json" -Body $body
        $script:entry = $resp.data.workspaceOrError.locationEntries | Select-Object -First 1
        $script:entry -and $script:entry.loadStatus -eq "LOADED"
    } "Dagster to load the project" 120
    if ($entry.locationOrLoadError.__typename -eq "PythonError") {
        Write-Warning "Dagster could not load the project: $($entry.locationOrLoadError.message)"
        Write-Warning "Details in logs\dagster.log"
    } else {
        Write-Host "Dagster     project loaded, schedules running"
    }
}

# 5. Local LLM for "Ask your data" (optional: the rest of the demo works without it)
$ollamaUrl = "http://127.0.0.1:11434"
$model = "qwen2.5-coder:3b"
$envFile = Join-Path $root ".env"
if (Test-Path $envFile) {
    foreach ($line in Get-Content $envFile) {
        if ($line -match '^\s*OLLAMA_MODEL\s*=\s*(.+)$') { $model = $Matches[1].Trim() }
    }
}
function Test-Ollama { try { Invoke-RestMethod "$ollamaUrl/api/version" -TimeoutSec 2 | Out-Null; $true } catch { $false } }
if (-not (Test-Ollama)) {
    $ollama = Join-Path $env:LOCALAPPDATA "Programs\Ollama\ollama.exe"
    if (Test-Path $ollama) {
        Start-Process -FilePath $ollama -ArgumentList "serve" -WindowStyle Hidden
        try { Wait-Until { Test-Ollama } "Ollama" 30 } catch { }
    }
}
if (Test-Ollama) {
    # Load the model now, in the background, so the first question is fast. The
    # command is passed encoded: quotes inside a plain -Command get stripped.
    $preload = @{ model = $model; keep_alive = "30m" } | ConvertTo-Json -Compress
    $command = "Invoke-RestMethod '$ollamaUrl/api/generate' -Method Post -ContentType 'application/json' " +
               "-Body '$preload' -TimeoutSec 300 | Out-Null"
    $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($command))
    Start-Process -FilePath "powershell.exe" -WindowStyle Hidden -ArgumentList "-NoProfile", "-EncodedCommand", $encoded
    Write-Host "Ollama      running, loading $model in the background"
} else {
    Write-Host "Ollama      not running: 'Ask your data' is unavailable (install: winget install Ollama.Ollama)"
}

$health = Invoke-RestMethod "$apiUrl/health"
Write-Host "Health      $($health.status), database $($health.database)"
Write-Host ""
Write-Host "Dashboard   $apiUrl/dashboard"
Write-Host "API docs    $apiUrl/docs"
if ($WithDagster) { Write-Host "Dagster     $dagsterUrl" }
Write-Host "Stop with   .\stop_demo.ps1"

if (-not $NoBrowser) {
    Start-Process "$apiUrl/dashboard"
    if ($WithDagster) { Start-Process "$dagsterUrl/asset-groups" }
}
