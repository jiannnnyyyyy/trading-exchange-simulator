$ErrorActionPreference = 'Stop'

# 一键回归：构建 → 单测 → HTTP 契约/WAL 自恢复 → 协议网关冒烟 → gt-auto 全量场景 →
# 崩溃重启恢复 → 优雅停机。全部使用临时目录，不改动 data/ 下的运行状态。

$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$buildDir = Join-Path $projectRoot 'build'
$exePath = Join-Path $buildDir 'exchange-simulator.exe'
$tempRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("exchange-simulator-cpp-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $tempRoot | Out-Null

function Convert-ToTomlPath([string] $path) {
    return $path.Replace('\', '/')
}

$sseSymbols = Convert-ToTomlPath (Join-Path $projectRoot 'data/sse/symbol_data.csv')
$sseAccounts = Convert-ToTomlPath (Join-Path $projectRoot 'data/sse/account_data.csv')
$szseSymbols = Convert-ToTomlPath (Join-Path $projectRoot 'data/szse/symbol_data.csv')
$szseAccounts = Convert-ToTomlPath (Join-Path $projectRoot 'data/szse/account_data.csv')
$sseWal = Convert-ToTomlPath (Join-Path $tempRoot 'sse.wal')
$sseAudit = Convert-ToTomlPath (Join-Path $tempRoot 'sse-orders.jsonl')
$szseWal = Convert-ToTomlPath (Join-Path $tempRoot 'szse.wal')
$szseAudit = Convert-ToTomlPath (Join-Path $tempRoot 'szse-orders.jsonl')
$configPath = Join-Path $tempRoot 'config.toml'
$stdoutPath = Join-Path $tempRoot 'stdout.log'
$stderrPath = Join-Path $tempRoot 'stderr.log'
$sseReportPath = Join-Path $tempRoot 'gt-auto-sse.log'
$szseReportPath = Join-Path $tempRoot 'gt-auto-szse.log'

$config = @"
[logging]
level = "info"
description = """TOML multiline metadata # remains part of the string
second line"""
sample_levels = ["debug", "info", "warn"]

[sse]
enabled = true
server_port = 8080
gateway_port = 9010
gateway_protocol = "sse"
[sse.matcher]
symbol_info_path = "$sseSymbols"
account_info_path = "$sseAccounts"
[sse.matcher.persistence]
wal_path = "$sseWal"
orders_log_path = "$sseAudit"

[szse]
enabled = true
server_port = 8081
gateway_port = 9011
gateway_protocol = "szse"
[szse.matcher]
symbol_info_path = "$szseSymbols"
account_info_path = "$szseAccounts"
[szse.matcher.persistence]
wal_path = "$szseWal"
orders_log_path = "$szseAudit"
"@
Set-Content -LiteralPath $configPath -Value $config -Encoding UTF8

$process = $null
try {
    cmake -S $projectRoot -B $buildDir -DCMAKE_BUILD_TYPE=Release
    if ($LASTEXITCODE -ne 0) { throw 'CMake configure failed' }
    cmake --build $buildDir --config Release
    if ($LASTEXITCODE -ne 0) { throw 'C++ build failed' }
    ctest --test-dir $buildDir -C Release --output-on-failure
    if ($LASTEXITCODE -ne 0) { throw 'C++ unit tests failed' }

    # 单实例 HTTP 契约 + 原生 WAL 自恢复（不依赖任何外部参考实现）
    python (Join-Path $projectRoot 'tests/http_contract.py') $exePath
    if ($LASTEXITCODE -ne 0) { throw 'HTTP contract / WAL recovery test failed' }

    $invalidTomlPath = Join-Path $tempRoot 'invalid-config.toml'
    Set-Content -LiteralPath $invalidTomlPath -Value "[sse`nenabled = true`n[sse.matcher`n" -Encoding UTF8
    & $exePath --config $invalidTomlPath *> (Join-Path $tempRoot 'invalid-config.log')
    if ($LASTEXITCODE -eq 0) { throw 'Malformed TOML configuration was accepted' }
    $wrongConfigTypePath = Join-Path $tempRoot 'wrong-config-type.toml'
    $wrongConfigType = $config.Replace('gateway_port = 9010', 'gateway_port = "9010"')
    Set-Content -LiteralPath $wrongConfigTypePath -Value $wrongConfigType -Encoding UTF8
    & $exePath --config $wrongConfigTypePath *> (Join-Path $tempRoot 'wrong-config-type.log')
    if ($LASTEXITCODE -eq 0) { throw 'TOML field with the wrong type was accepted' }

    # gt-auto 直接使用仓库内已编译的可执行文件；仅当它缺失且本地有 Go 工具链时才现场构建
    $gtAutoExe = Join-Path $projectRoot 'tools/gt-auto/bin/gt-auto.exe'
    if (-not (Test-Path -LiteralPath $gtAutoExe)) {
        if (-not (Test-Path -LiteralPath (Join-Path $projectRoot 'tools/go/bin/go.exe'))) {
            throw "缺少 $gtAutoExe；如需重建请先把 Go 工具链放到 tools/go（见 tools/build-gt-auto.ps1）"
        }
        & (Join-Path $projectRoot 'tools/build-gt-auto.ps1')
    }

    $process = Start-Process -FilePath $exePath -ArgumentList @('--config', $configPath) `
        -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath

    $ready = $false
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        try {
            $null = Invoke-RestMethod 'http://127.0.0.1:8080/health' -TimeoutSec 1
            $null = Invoke-RestMethod 'http://127.0.0.1:8081/health' -TimeoutSec 1
            $ready = $true
            break
        } catch {
            if ($process.HasExited) { throw "Service exited early. $((Get-Content $stderrPath -Raw -ErrorAction SilentlyContinue))" }
            Start-Sleep -Milliseconds 250
        }
    }
    if (-not $ready) { throw 'HTTP services did not become ready on ports 8080 and 8081' }

    python (Join-Path $projectRoot 'tests/gateway_smoke.py')
    if ($LASTEXITCODE -ne 0) { throw 'SSE/SZSE gateway smoke tests failed' }

    & $gtAutoExe --config (Join-Path $projectRoot 'testcase/sse/gw-auto-sse.toml') `
        --casePath (Join-Path $projectRoot 'testcase/sse/sse_test_case.csv') --report '' *> $sseReportPath
    if ($LASTEXITCODE -ne 0) {
        Get-Content $sseReportPath -Tail 45
        throw 'SSE gt-auto test cases failed'
    }
    $sseSummary = (Get-Content $sseReportPath | Select-String 'Run summary').Line
    if ($sseSummary -notmatch '14 step\(s\): 14 passed, 0 failed') {
        throw "Unexpected SSE gt-auto summary: $sseSummary"
    }
    & $gtAutoExe --config (Join-Path $projectRoot 'testcase/szse/gw-auto-szse.toml') `
        --casePath (Join-Path $projectRoot 'testcase/szse/szse_test_case.csv') --report '' *> $szseReportPath
    if ($LASTEXITCODE -ne 0) {
        Get-Content $szseReportPath -Tail 45
        throw 'SZSE gt-auto test cases failed'
    }
    $szseSummary = (Get-Content $szseReportPath | Select-String 'Run summary').Line
    if ($szseSummary -notmatch '10 step\(s\): 10 passed, 0 failed') {
        throw "Unexpected SZSE gt-auto summary: $szseSummary"
    }

    # 崩溃重启：强杀后重启，重放原生 WAL，运行汇总与订单状态必须与重启前一致
    $before = Invoke-RestMethod 'http://127.0.0.1:8080/admin/state'
    $sseOrderBefore = Invoke-RestMethod 'http://127.0.0.1:8080/orders/88003'
    Stop-Process -Id $process.Id -Force
    $process.WaitForExit()
    $process = Start-Process -FilePath $exePath -ArgumentList @('--config', $configPath) `
        -WorkingDirectory $projectRoot -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
    $recovered = $false
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        try {
            $null = Invoke-RestMethod 'http://127.0.0.1:8080/health' -TimeoutSec 1
            $null = Invoke-RestMethod 'http://127.0.0.1:8081/health' -TimeoutSec 1
            $recovered = $true
            break
        } catch {
            if ($process.HasExited) { throw "WAL recovery restart failed. $((Get-Content $stderrPath -Raw -ErrorAction SilentlyContinue))" }
            Start-Sleep -Milliseconds 250
        }
    }
    if (-not $recovered) { throw 'Services did not become ready after WAL replay' }
    $after = Invoke-RestMethod 'http://127.0.0.1:8080/admin/state'
    $sseOrderAfter = Invoke-RestMethod 'http://127.0.0.1:8080/orders/88003'
    if ($after.orders_total -ne $before.orders_total -or
        $after.trades_total -ne $before.trades_total -or
        $after.registry_size -ne $before.registry_size -or
        $sseOrderAfter.status -ne $sseOrderBefore.status) {
        throw "Recovered state mismatch: before=$($before | ConvertTo-Json -Compress) after=$($after | ConvertTo-Json -Compress)"
    }
    Write-Output 'Native WAL crash-recovery test passed'

    Stop-Process -Id $process.Id -Force
    $process.WaitForExit()
    $process = $null
    python (Join-Path $projectRoot 'tests/shutdown_smoke.py')
    if ($LASTEXITCODE -ne 0) { throw 'Graceful shutdown smoke test failed' }
} finally {
    if ($process -and -not $process.HasExited) {
        Stop-Process -Id $process.Id -Force
        $process.WaitForExit()
    }
    if (Test-Path -LiteralPath $tempRoot) {
        $resolvedTempRoot = (Resolve-Path -LiteralPath $tempRoot).Path
        $resolvedTempParent = (Resolve-Path -LiteralPath ([System.IO.Path]::GetTempPath())).Path
        if ($resolvedTempRoot.StartsWith($resolvedTempParent, [System.StringComparison]::OrdinalIgnoreCase)) {
            Remove-Item -LiteralPath $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}
