<#
.SYNOPSIS
    启动本地开发所需的 MySQL 8.0 与 Redis 7 容器并等待健康检查通过。
#>
[CmdletBinding()]
param(
    [int]$WaitTimeoutSeconds = 180
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $RepoRoot
try {
    Write-Host "[FluxGate] Starting mysql and redis containers (waiting up to ${WaitTimeoutSeconds}s for healthy)..." -ForegroundColor Cyan
    docker compose up -d --wait --wait-timeout $WaitTimeoutSeconds mysql redis
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose up failed with exit code $LASTEXITCODE"
    }

    Write-Host "[FluxGate] Infrastructure services are healthy:" -ForegroundColor Green
    docker compose ps mysql redis
}
finally {
    Pop-Location
}
