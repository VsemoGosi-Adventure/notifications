param([switch]$NoCompose)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if (-not $NoCompose) {
        docker compose up -d --build
        if ($LASTEXITCODE -ne 0) { throw 'Compose failed' }
    }
    go run ./cmd/smoke
    if ($LASTEXITCODE -ne 0) { throw 'Smoke test failed' }
} finally { Pop-Location }
