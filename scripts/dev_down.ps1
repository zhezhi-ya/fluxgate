<#
.SYNOPSIS
    停止并移除本地开发 Docker Compose 容器（默认保留数据卷，传 -RemoveVolumes 可一并清理数据卷）。
#>
[CmdletBinding()]
param(
    [switch]$RemoveVolumes
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $RepoRoot
try {
    if ($RemoveVolumes) {
        Write-Host "[FluxGate] Stopping containers and removing named volumes..." -ForegroundColor Yellow
        docker compose down -v
    }
    else {
        Write-Host "[FluxGate] Stopping containers (named volumes preserved)..." -ForegroundColor Cyan
        docker compose down
    }

    if ($LASTEXITCODE -ne 0) {
        throw "docker compose down failed with exit code $LASTEXITCODE"
    }
}
finally {
    Pop-Location
}
