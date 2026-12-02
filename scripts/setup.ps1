$ErrorActionPreference = "Stop"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Error "Docker is not installed or is not on PATH. Install Docker Desktop for Windows, enable its WSL 2 backend, start Docker Desktop, then rerun .\scripts\setup.ps1. See README.md."
}

docker info --format '{{.ServerVersion}}' *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker is installed but its engine is not running. Start Docker Desktop and rerun .\scripts\setup.ps1."
}

docker compose version *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker Compose v2 is unavailable. Update Docker Desktop, then rerun .\scripts\setup.ps1."
}

$root = Split-Path -Parent $PSScriptRoot
$configDir = Join-Path $root "config"
$templatePath = Join-Path $configDir "garage.toml.template"
$garageConfigPath = Join-Path $configDir "garage.toml"
$envPath = Join-Path $root ".env"

function New-HexSecret([int]$ByteCount) {
    $bytes = [byte[]]::new($ByteCount)
    $generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $generator.GetBytes($bytes)
    } finally {
        $generator.Dispose()
    }
    return [BitConverter]::ToString($bytes).Replace("-", "").ToLowerInvariant()
}

function New-Base64Secret([int]$ByteCount) {
    $bytes = [byte[]]::new($ByteCount)
    $generator = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try {
        $generator.GetBytes($bytes)
    } finally {
        $generator.Dispose()
    }
    return [Convert]::ToBase64String($bytes)
}

$existing = @{}
if (Test-Path $envPath) {
    foreach ($line in Get-Content -Path $envPath) {
        if ($line -match '^([A-Z0-9_]+)=(.*)$') {
            $existing[$Matches[1]] = $Matches[2]
        }
    }
}

function Get-OrCreate([string]$Name, [string]$GeneratedValue) {
    if ($existing.ContainsKey($Name) -and $existing[$Name]) {
        return $existing[$Name]
    }
    return $GeneratedValue
}

$rpcSecret = Get-OrCreate "GARAGE_RPC_SECRET" (New-HexSecret 32)
$adminToken = Get-OrCreate "GARAGE_ADMIN_TOKEN" (New-Base64Secret 32)
$accessKey = Get-OrCreate "GARAGE_DEFAULT_ACCESS_KEY" "GK$(New-HexSecret 16)"
$secretKey = Get-OrCreate "GARAGE_DEFAULT_SECRET_KEY" (New-HexSecret 32)
$supersetSecret = Get-OrCreate "SUPERSET_SECRET_KEY" (New-HexSecret 32)
$postgresPassword = Get-OrCreate "POSTGRES_PASSWORD" (New-HexSecret 24)
$supersetAdminPassword = Get-OrCreate "SUPERSET_ADMIN_PASSWORD" (New-HexSecret 24)
$grafanaAdminPassword = Get-OrCreate "GRAFANA_ADMIN_PASSWORD" (New-HexSecret 24)
$userAgent = Get-OrCreate "WIKIPULSE_USER_AGENT" "WikiPulse/0.1 (educational project; contact: update-this-value)"

@"
GARAGE_RPC_SECRET=$rpcSecret
GARAGE_ADMIN_TOKEN=$adminToken
GARAGE_DEFAULT_ACCESS_KEY=$accessKey
GARAGE_DEFAULT_SECRET_KEY=$secretKey
SUPERSET_SECRET_KEY=$supersetSecret
POSTGRES_DB=wikipulse
POSTGRES_USER=wikipulse
POSTGRES_PASSWORD=$postgresPassword
SUPERSET_ADMIN_USERNAME=admin
SUPERSET_ADMIN_PASSWORD=$supersetAdminPassword
GRAFANA_ADMIN_PASSWORD=$grafanaAdminPassword
WIKIPULSE_USER_AGENT=$userAgent
"@ | Set-Content -Path $envPath -Encoding ascii

$template = Get-Content -Path $templatePath -Raw
$config = $template.Replace("@@GARAGE_RPC_SECRET@@", $rpcSecret)
$config = $config.Replace("@@GARAGE_ADMIN_TOKEN@@", $adminToken)
$config | Set-Content -Path $garageConfigPath -Encoding ascii

New-Item -ItemType Directory -Force -Path (Join-Path $root "data\archive"), (Join-Path $root "data\checkpoints") | Out-Null
Write-Host "Local development secrets and Garage configuration created."
Write-Host "Start the stack with: docker compose up -d"
