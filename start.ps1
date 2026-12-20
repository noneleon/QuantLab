param(
    [switch]$Debug,
    [int]$Port = 8765
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $Root

$distIndex = "$Root\web\dist\index.html"
$needsWebBuild = -not (Test-Path $distIndex)
if (-not $needsWebBuild) {
    $distTime = (Get-Item $distIndex).LastWriteTimeUtc
    $latestSrc = Get-ChildItem "$Root\web\src" -Recurse -File | Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
    if ($latestSrc -and $latestSrc.LastWriteTimeUtc -gt $distTime) {
        $needsWebBuild = $true
    }
}

if ($needsWebBuild) {
    Write-Host "[QuantLab] Building Web UI..." -ForegroundColor Cyan
    Push-Location "$Root\web"
    npm run build
    if ($LASTEXITCODE -ne 0) { Pop-Location; exit $LASTEXITCODE }
    Pop-Location
}

$env:QUANTLAB_PORT = "$Port"
$env:QUANTLAB_ROOT = "$Root"

$vcvars = @(
    "C:\Program Files (x86)\Microsoft Visual Studio\2022\BuildTools\VC\Auxiliary\Build\vcvars64.bat",
    "C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat"
) | Where-Object { Test-Path $_ } | Select-Object -First 1

$profileFlag = if ($Debug) { "" } else { "--release" }
$binPath = if ($Debug) { "$Root\target\debug\quantlab-server.exe" } else { "$Root\target\release\quantlab-server.exe" }

Get-Process quantlab-server -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue

$profileName = if ($Debug) { "debug" } else { "release" }
Write-Host "[QuantLab] Building Rust Engine ($profileName)..." -ForegroundColor Cyan
if ($vcvars) {
    cmd /c "`"$vcvars`" >nul && cd /d `"$Root`" && cargo build $profileFlag --bin quantlab-server"
} else {
    cargo build $profileFlag --bin quantlab-server
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "[QuantLab] Starting QuantLab Server on http://127.0.0.1:$Port ..." -ForegroundColor Green
& $binPath
