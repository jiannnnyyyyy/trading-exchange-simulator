# Manual build script (equivalent to the CMake/Ninja build), sequential compile.
#
# Why this exists: the sandbox blocks programs from capturing child process output
# through pipes, so ninja hangs in child process management here, and a plain
# `& g++ ...` loses the compiler's diagnostics. Every child process therefore runs
# through Start-Process with redirected stdout/stderr, and diagnostics are echoed
# on failure. Normal development should still use cmake + Ninja.
#
# Usage: .\scripts\build_manual.ps1
# NOTE: keep this file pure ASCII - Windows PowerShell 5.1 parses it as ANSI.

param(
    [string]$Cxx = '',
    [string]$Ar = ''
)

$ErrorActionPreference = 'Stop'

function Resolve-Tool([string]$explicit, [string]$name, [string]$fallback) {
    if ($explicit) { return $explicit }
    $found = Get-Command $name -ErrorAction SilentlyContinue
    if ($found) { return $found.Source }
    if (Test-Path $fallback) { return $fallback }
    throw ("cannot find " + $name + "; pass -Cxx/-Ar explicitly")
}

# Default toolchain on this machine is the WinGet-installed MinGW-w64; a g++ on
# PATH wins if there is one.
$winget = 'C:/Users/86186/AppData/Local/Microsoft/WinGet/Packages/BrechtSanders.WinLibs.POSIX.UCRT_Microsoft.Winget.Source_8wekyb3d8bbwe/mingw64/bin'
$Cxx = Resolve-Tool $Cxx 'g++' ($winget + '/c++.exe')
$Ar = Resolve-Tool $Ar 'gcc-ar' ($winget + '/gcc-ar.exe')

$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$build = Join-Path $root 'build'
New-Item -ItemType Directory -Force -Path $build | Out-Null

# Mirrors the CMake Release configuration: -O3 -DNDEBUG; tests add -UNDEBUG for assert
#
# IMPORTANT: do NOT add -pthread. On this MinGW-w64 (ucrt, posix-seh) toolchain
# -pthread injects the winpthreads CRT model, and asio's internal helper threads
# then fail to start (_beginthreadex returns 0 -> "thread: operation not supported").
# CMake's Threads::Threads adds nothing here either, so both builds stay identical.
$common = @('-std=c++20', '-O3', '-DNDEBUG')
$coreIncludes = @('-I', (Join-Path $root 'native/include'), '-I', (Join-Path $root 'third_party/tomlplusplus'))
$exeIncludes = $coreIncludes + @('-I', (Join-Path $root 'third_party/asio/include'))
$exeDefines = @('-DASIO_STANDALONE', '-D_WIN32_WINNT=0x0A00')
$windowsLibs = @('-lws2_32', '-lmswsock', '-lkernel32', '-luser32', '-lgdi32', '-lwinspool',
    '-lshell32', '-lole32', '-loleaut32', '-luuid', '-lcomdlg32', '-ladvapi32')

# Runs a tool and turns a non-zero exit into a hard failure with diagnostics.
#
# Two sandbox/tooling quirks are handled here:
#  - piping a child's stdout through PowerShell can fail under the sandbox, so the
#    child writes straight to the console and only stderr is redirected to a file;
#  - Start-Process + WaitForExit does not populate ExitCode in this shell, so the
#    script uses "& tool" plus $LASTEXITCODE, which is reliable.
$toolLog = Join-Path $build 'tmp'
New-Item -ItemType Directory -Force -Path $toolLog | Out-Null

function Invoke-Tool([string]$tool, [string[]]$arguments, [string]$what) {
    $stderrFile = Join-Path $toolLog 'tool.err'
    & $tool @arguments 2> $stderrFile
    if ($LASTEXITCODE -ne 0) {
        Write-Output ("---- " + $what + " failed (exit " + $LASTEXITCODE + ") ----")
        Get-Content -LiteralPath $stderrFile -ErrorAction SilentlyContinue | Select-Object -First 60
        throw ($what + " failed")
    }
}

function Compile([string]$source, [string]$object, [string[]]$includes, [string[]]$extra) {
    Write-Output ("compile " + (Split-Path $source -Leaf))
    $arguments = @($common) + $includes + $extra + @('-c', $source, '-o', $object)
    Invoke-Tool $Cxx $arguments ("compile " + $source)
}

function Link([string]$target, [string[]]$objects, [string[]]$libs) {
    $output = Join-Path $build $target
    Write-Output ("link " + $target)
    Invoke-Tool $Cxx (@($common) + $objects + $libs + @('-o', $output)) ("link " + $target)
}

$coreObjects = @()
foreach ($name in @('matching_core', 'base_info', 'protocol', 'gateway', 'pipeline', 'runtime', 'wal')) {
    $object = Join-Path $build ($name + '.obj')
    Compile (Join-Path $root ('native/src/' + $name + '.cpp')) $object $coreIncludes @()
    $coreObjects += $object
}

$library = Join-Path $build 'libexchange_simulator_core.a'
if (Test-Path $library) { Remove-Item $library }
Invoke-Tool $Ar (@('rcs', $library) + $coreObjects) 'archive core library'

Compile (Join-Path $root 'native/src/http_server.cpp') (Join-Path $build 'http_server.obj') $exeIncludes $exeDefines
Compile (Join-Path $root 'native/src/main.cpp') (Join-Path $build 'main.obj') $exeIncludes $exeDefines
Link 'exchange-simulator.exe' @((Join-Path $build 'http_server.obj'), (Join-Path $build 'main.obj'), $library) $windowsLibs

# Tests (assert enabled). The HTTP transport test carries its own http_server.obj
# and does not need the core library.
$tests = @(
    @{ Name = 'exchange_simulator_core_tests'; Source = 'native/tests/matching_core_test.cpp'; Assert = $true; Asio = $false },
    @{ Name = 'exchange_simulator_async_tests'; Source = 'native/tests/pipeline_async_test.cpp'; Assert = $true; Asio = $false },
    @{ Name = 'exchange_simulator_http_tests'; Source = 'native/tests/http_server_test.cpp'; Assert = $true; Asio = $true }
)
foreach ($test in $tests) {
    $object = Join-Path $build ($test.Name + '.obj')
    $extra = @()
    $includes = $coreIncludes
    $objects = @($object)
    if ($test.Assert) { $extra += '-UNDEBUG' }
    if ($test.Asio) {
        $includes = $exeIncludes
        $extra += $exeDefines
        $companion = Join-Path $build 'http_server_test.obj'
        Compile (Join-Path $root 'native/src/http_server.cpp') $companion $exeIncludes $exeDefines
        $objects += $companion
    } else {
        $objects += $library
    }
    Compile (Join-Path $root $test.Source) $object $includes $extra
    Link ($test.Name + '.exe') $objects $windowsLibs
}

# Micro benchmarks and the load generator (not part of ctest)
Compile (Join-Path $root 'native/tests/pipeline_bench.cpp') (Join-Path $build 'pipeline_bench.obj') $coreIncludes @()
Link 'exchange_simulator_pipeline_bench.exe' @((Join-Path $build 'pipeline_bench.obj'), $library) $windowsLibs

Compile (Join-Path $root 'native/tests/http_bench.cpp') (Join-Path $build 'http_bench.obj') $exeIncludes (@($exeDefines) + @('-O2'))
Link 'exchange_simulator_http_bench.exe' @((Join-Path $build 'http_bench.obj')) $windowsLibs

Write-Output ('build finished: ' + $build)
