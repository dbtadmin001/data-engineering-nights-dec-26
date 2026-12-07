param(
    [string]$Destination = ".state/backups",
    [switch]$Execute
)
$ErrorActionPreference = "Stop"
$resolvedRoot = (Resolve-Path ".").Path
$target = [IO.Path]::GetFullPath((Join-Path $resolvedRoot $Destination))
if (-not $target.StartsWith($resolvedRoot, [StringComparison]::OrdinalIgnoreCase)) {
    throw "Backup destination must stay inside the repository workspace."
}
$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$backup = Join-Path $target $stamp
$items = @(
    "docker-compose.yml",
    "platforms/onprem",
    "projects/flight_ops_intelligence/analytics",
    "projects/flight_ops_intelligence/contracts",
    "projects/flight_ops_intelligence/config"
)
Write-Output "Backup plan: $backup"
$items | ForEach-Object { Write-Output "  include $_" }
Write-Output "Runtime data: export MinIO warehouse with version-preserving mc mirror separately."
if (-not $Execute) {
    Write-Output "Dry run only. Re-run with -Execute after reviewing the plan."
    exit 0
}
New-Item -ItemType Directory -Path $backup -Force | Out-Null
foreach ($item in $items) {
    $source = Join-Path $resolvedRoot $item
    $destination = Join-Path $backup $item
    New-Item -ItemType Directory -Path (Split-Path $destination) -Force | Out-Null
    Copy-Item -LiteralPath $source -Destination $destination -Recurse
}
$manifest = Get-ChildItem -Path $backup -File -Recurse | Get-FileHash -Algorithm SHA256
$manifest | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $backup "SHA256SUMS.json")
Write-Output "Configuration backup completed: $backup"
