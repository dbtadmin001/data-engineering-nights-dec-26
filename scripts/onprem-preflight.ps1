[CmdletBinding()]
param(
    [ValidateSet("dev", "test", "prod")]
    [string]$Environment = "dev"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Assert-Condition([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

Assert-Condition ([bool](Get-Command docker -ErrorAction SilentlyContinue)) "Docker Desktop/Engine is required."
docker compose version | Out-Null
docker info | Out-Null
Assert-Condition (Test-Path ".env") "Create .env from .env.example and supply secrets before deploying."

$values = @{}
Get-Content .env | ForEach-Object {
    if ($_ -match '^\s*([^#=]+)=(.*)$') { $values[$matches[1].Trim()] = $matches[2].Trim() }
}
foreach ($name in "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "GRAFANA_ADMIN_PASSWORD") {
    Assert-Condition ($values.ContainsKey($name) -and -not [string]::IsNullOrWhiteSpace($values[$name])) "$name must be set in .env."
    Assert-Condition ($values[$name] -notmatch 'change-me|example|placeholder') "$name contains a development placeholder."
}

docker compose config --quiet
$missingDockerfiles = @(
    Select-String -Path docker-compose.yml -Pattern '^\s*dockerfile:\s*(.+)$' |
        ForEach-Object { $_.Matches.Groups[1].Value.Trim() } |
        Where-Object { -not (Test-Path $_) } |
        Sort-Object -Unique
)
Assert-Condition ($missingDockerfiles.Count -eq 0) "Compose references missing Dockerfiles: $($missingDockerfiles -join ', ')"
Write-Host "On-prem preflight passed for $Environment. Deploy only from an immutable, reviewed release tag."
