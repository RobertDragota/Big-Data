[CmdletBinding()]
param(
    [ValidateRange(1, 7)]
    [int]$Days = 7,
    [switch]$SkipHistory,
    [switch]$NoBrowser
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

function Test-DockerEngine {
    $previousPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        & docker info --format '{{.OSType}}' *> $null
        return $LASTEXITCODE -eq 0
    } finally {
        $ErrorActionPreference = $previousPreference
    }
}

function Invoke-Compose {
    & docker compose @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed (exit $LASTEXITCODE): docker compose $($args -join ' '). See docker compose logs --tail 100."
    }
}

function Wait-Endpoint([string]$Name, [string]$Url) {
    $deadline = (Get-Date).AddMinutes(3)
    $lastError = ""
    do {
        try {
            $null = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 5
            Write-Host "$Name is ready: $Url"
            return
        } catch {
            $lastError = $_.Exception.Message
            Start-Sleep -Seconds 3
        }
    } while ((Get-Date) -lt $deadline)
    throw "$Name did not become ready at $Url. $lastError"
}

Push-Location $root
try {
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
        throw "Install Docker Desktop with the WSL 2 backend, then rerun this script."
    }
    if (-not (Test-DockerEngine)) {
        $desktop = Join-Path $env:ProgramFiles "Docker\Docker\Docker Desktop.exe"
        if (-not (Test-Path $desktop)) {
            throw "Start your Docker engine, then rerun this script."
        }
        Write-Host "Starting Docker Desktop..."
        Start-Process $desktop
        $deadline = (Get-Date).AddMinutes(3)
        do {
            Start-Sleep -Seconds 3
            if (Test-DockerEngine) { break }
        } while ((Get-Date) -lt $deadline)
        if (-not (Test-DockerEngine)) {
            throw "Docker Desktop did not become ready. Check its WSL 2 / Linux container settings."
        }
    }

    if (-not (Test-Path ".env") -or -not (Test-Path "config\garage.toml")) {
        & (Join-Path $PSScriptRoot "setup.ps1")
    }
    Invoke-Compose --profile tools --profile batch --profile stream --profile live --profile dashboards config --quiet
    Write-Host "Building application images (the first Spark build downloads Java and Python dependencies)..."
    Invoke-Compose --profile tools --profile batch --profile stream --profile live --profile dashboards build
    Write-Host "Starting core services..."
    Invoke-Compose up -d --wait --wait-timeout 180

    if (-not $SkipHistory) {
        Write-Host "Stopping live workers before collection/batch processing; archives and checkpoints are preserved."
        Invoke-Compose --profile live --profile stream stop live-collector spark-stream
        Write-Warning "Use a descriptive WIKIPULSE_USER_AGENT with project contact details in .env."
        Write-Host "Collecting $Days day(s) of rowiki edit/new events..."
        Invoke-Compose --profile tools run --rm -T collector collect --days $Days
        Write-Host "Building Delta tables and PostgreSQL summaries..."
        Invoke-Compose --profile batch run --rm -T spark-batch
    }

    if (-not $SkipHistory) {
        # Burst windows use an event-time watermark; replaying older events after live ones would drop them as late.
        $burstCheckpoint = Join-Path $root "data\checkpoints\bursts"
        if (Test-Path $burstCheckpoint) {
            Remove-Item -Recurse -Force $burstCheckpoint
        }
    }
    Write-Host "Starting Spark streaming..."
    Invoke-Compose --profile stream up -d --force-recreate spark-stream
    $deadline = (Get-Date).AddMinutes(5)
    do {
        Start-Sleep -Seconds 5
        $streamLogs = (& docker compose --profile stream logs --no-color spark-stream 2>&1) -join "`n"
        if ($streamLogs -match "Stream processing failed") {
            throw "spark-stream failed. Inspect docker compose logs --tail 100 spark-stream."
        }
    } while ($streamLogs -notmatch "WikiPulse streaming queries are running" -and (Get-Date) -lt $deadline)
    if ($streamLogs -notmatch "WikiPulse streaming queries are running") {
        throw "spark-stream did not start its queries. Inspect docker compose logs --tail 100 spark-stream."
    }
    if (-not $SkipHistory) {
        Write-Host "Replaying the archived week through Kafka (as in the demo design)..."
        Invoke-Compose --profile tools run --rm -T replay --rate-multiplier 60 --max-delay-seconds 0
        Start-Sleep -Seconds 30
    }
    Write-Host "Starting continuous live collection..."
    Invoke-Compose --profile live up -d live-collector

    Write-Host "Starting dashboards..."
    Invoke-Compose --profile dashboards up -d grafana superset
    Wait-Endpoint "Grafana" "http://localhost:3000/api/health"
    Wait-Endpoint "Superset" "http://localhost:8088/health"
    Wait-Endpoint "Prometheus" "http://localhost:9090/-/ready"
    Wait-Endpoint "Garage Admin API" "http://localhost:3903/health"
    Wait-Endpoint "WikiPulse metrics" "http://localhost:8001/metrics"
    Wait-Endpoint "Kafka metrics" "http://localhost:9308/metrics"
    foreach ($service in @("spark-stream", "live-collector")) {
        $ids = @(Invoke-Compose --profile stream --profile live ps --status running -q $service)
        if ($ids.Count -ne 1) {
            throw "$service is not running. Inspect docker compose logs --tail 100 $service."
        }
    }
    Invoke-Compose --profile stream --profile live --profile dashboards ps -a
    if (-not $NoBrowser) {
        foreach ($url in @(
            "http://localhost:3000",
            "http://localhost:8088",
            "http://localhost:9090/targets",
            "http://localhost:3903/health",
            "http://localhost:8001/metrics",
            "http://localhost:9308/metrics"
        )) {
            Start-Process $url
        }
    }
    Write-Host "Started. Live collection continues in Docker after this terminal closes."
    Write-Host "Passwords and Garage admin token: .env (do not share). Garage is an API, not a web dashboard."
    Write-Host "Logs: docker compose logs -f live-collector spark-stream"
    Write-Host "Stop everything, keeping data: docker compose --profile live --profile stream --profile dashboards down"
} finally {
    Pop-Location
}
