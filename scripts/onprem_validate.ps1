param(
    [ValidateSet("dev", "test", "prod")]
    [string]$Environment = "dev",
    [string]$ReleaseVersion = "dev"
)
$ErrorActionPreference = "Stop"

if ($Environment -eq "prod" -and $ReleaseVersion -eq "dev") {
    throw "Production requires an immutable non-dev release version."
}
$required = @("MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "GRAFANA_ADMIN_PASSWORD")
foreach ($name in $required) {
    $value = [Environment]::GetEnvironmentVariable($name)
    if ($Environment -eq "prod" -and [string]::IsNullOrWhiteSpace($value)) {
        throw "Production requires $name from the runtime secret source."
    }
}
if ($Environment -eq "prod" -and $env:MINIO_SECRET_KEY.Length -lt 20) {
    throw "Production MINIO_SECRET_KEY must contain at least 20 characters."
}
if ($Environment -eq "prod" -and $env:FLIGHT_DASHBOARD_BIND_ADDRESS -ne "0.0.0.0") {
    throw "Set FLIGHT_DASHBOARD_BIND_ADDRESS deliberately for production."
}

docker compose --profile flight-integration --profile flight-lakehouse `
    --profile flight-observability config --quiet
if ($LASTEXITCODE -ne 0) { throw "Docker Compose validation failed." }
Write-Output "on-prem configuration valid: environment=$Environment release=$ReleaseVersion"
