$ErrorActionPreference = 'Stop'

$toolRoot = (Resolve-Path (Join-Path $PSScriptRoot 'gt-auto')).Path
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$goRoot = Join-Path $PSScriptRoot 'go'
$goExe = Join-Path $goRoot 'bin\go.exe'
$moduleCache = Join-Path $goRoot 'pkg\mod'
$goPath = Join-Path $goRoot 'gopath'
$binDir = Join-Path $toolRoot 'bin'
$exePath = Join-Path $binDir 'gt-auto.exe'

foreach ($directory in @($moduleCache, $goPath, $binDir)) {
    New-Item -ItemType Directory -Force -Path $directory | Out-Null
}

$env:GOMODCACHE = $moduleCache
$env:GOPATH = $goPath
$env:GOTOOLCHAIN = 'local'
$env:GOPROXY = 'https://proxy.golang.org,direct'
$env:GOSUMDB = 'off'

Push-Location $toolRoot
try {
    & $goExe build -o $exePath ./cmd/gt-auto/
    if ($LASTEXITCODE -ne 0) { throw 'gt-auto build failed' }
} finally {
    Pop-Location
}

Write-Output "gt-auto installed at $exePath"
