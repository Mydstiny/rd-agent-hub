<#
.SYNOPSIS
  Builds and packages RD Agent Hub for Windows (NSIS installer if tauri-cli/NSIS is available + portable ZIP + install script).

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File tools\package-windows.ps1
  powershell -ExecutionPolicy Bypass -File tools\package-windows.ps1 -SkipTests
#>
[CmdletBinding()]
param(
    [switch]$SkipTests,
    [switch]$SkipNsis,
    [string]$OutDir = ""
)

$ErrorActionPreference = "Stop"
$RootDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $RootDir

function Invoke-Checked {
    param([Parameter(Mandatory)][string]$Label, [Parameter(Mandatory)][scriptblock]$Block)
    & $Block
    if ($LASTEXITCODE -ne 0) { throw "$Label failed with exit code $LASTEXITCODE" }
}

function Require-Command($Name, $Hint) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Missing required tool '$Name'. $Hint"
    }
}

Require-Command "cargo" "Install Rust via https://rustup.rs"
Require-Command "node" "Install Node.js LTS via https://nodejs.org"
Require-Command "npm" "Install Node.js LTS via https://nodejs.org"

$Arch = if ($env:PROCESSOR_ARCHITECTURE -eq "ARM64") { "arm64" } else { "x64" }
$CargoToml = Get-Content (Join-Path $RootDir "Cargo.toml") -Raw
$VersionMatch = [regex]::Match($CargoToml, '(?m)^version\s*=\s*"([^"]+)"')
$Version = if ($VersionMatch.Success) { $VersionMatch.Groups[1].Value } else { "0.1.0" }

if ([string]::IsNullOrWhiteSpace($OutDir)) {
    $OutDir = Join-Path $RootDir "target\release\bundle\windows-dist"
}
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

Write-Host "==> [1/5] Building Svelte 5 Liquid Glass UI..." -ForegroundColor Cyan
Push-Location (Join-Path $RootDir "app\ui")
try {
    if (-not (Test-Path "node_modules")) {
        Invoke-Checked "npm ci" { npm ci }
    }
    Invoke-Checked "npm run check" { npm run check }
    Invoke-Checked "npm run build" { npm run build }
} finally {
    Pop-Location
}

if (-not $SkipTests) {
    Write-Host "==> [2/5] Running Rust workspace tests & schema check..." -ForegroundColor Cyan
    Invoke-Checked "schema check" { cargo run -p hub-proto --bin gen_schema -- --check }
    Invoke-Checked "cargo test" { cargo test --workspace }
} else {
    Write-Host "==> [2/5] Skipping Rust tests (-SkipTests)" -ForegroundColor Yellow
}

Write-Host "==> [3/5] Building release binaries (rd-agent-hub-app + hub-cli)..." -ForegroundColor Cyan
Invoke-Checked "cargo build app" { cargo build -p rd-agent-hub-app --release --features custom-protocol }
Invoke-Checked "cargo build cli" { cargo build -p hub-cli --release }

$AppExe = Join-Path $RootDir "target\release\rd-agent-hub-app.exe"
$CliExe = Join-Path $RootDir "target\release\hub-cli.exe"
if (-not (Test-Path $AppExe)) { throw "Expected binary not found: $AppExe" }

Write-Host "==> [4/5] Staging portable package + installer helper..." -ForegroundColor Cyan
$StageDir = Join-Path $OutDir "RD-Agent-Hub_${Version}_${Arch}"
if (Test-Path $StageDir) { Remove-Item -Recurse -Force $StageDir }
New-Item -ItemType Directory -Force -Path $StageDir | Out-Null

Copy-Item $AppExe (Join-Path $StageDir "rd-agent-hub-app.exe")
if (Test-Path $CliExe) { Copy-Item $CliExe (Join-Path $StageDir "hub-cli.exe") }
Copy-Item (Join-Path $RootDir "tools\install-windows.ps1") (Join-Path $StageDir "install-windows.ps1")
Copy-Item (Join-Path $RootDir "docs\INSTALL.md") (Join-Path $StageDir "INSTALL.md")

@"
RD Agent Hub (Windows) 快速安装说明
====================================

方式一：一键安装脚本（推荐，免管理员权限）
  右键「install-windows.ps1」→ 使用 PowerShell 运行，或在终端执行：
    powershell -ExecutionPolicy Bypass -File .\install-windows.ps1 -Autostart

  如需自动添加局域网/虚拟组网端口 9450 防火墙放行规则（需管理员权限）：
    powershell -ExecutionPolicy Bypass -File .\install-windows.ps1 -Autostart -AllowFirewall

方式二：直接运行便携版
  直接双击 rd-agent-hub-app.exe 即可在系统托盘启动。
  首次运行如遇 Windows Defender SmartScreen 提示，点击「更多信息」→「仍要运行」。

开机静默启动说明：
  应用内置「开机静默启动」开关（通过 --silent 参数驻留系统托盘，开机不会弹窗打扰）。
"@ | Set-Content -Encoding UTF8 (Join-Path $StageDir "安装与使用说明.txt")

$ZipPath = Join-Path $OutDir "RD-Agent-Hub_${Version}_${Arch}-portable.zip"
if (Test-Path $ZipPath) { Remove-Item -Force $ZipPath }
Compress-Archive -Path (Join-Path $StageDir "*") -DestinationPath $ZipPath -CompressionLevel Optimal

$Artifacts = @($ZipPath)

if (-not $SkipNsis) {
    $HasTauri = $false
    try {
        $null = & cargo tauri --version 2>$null
        if ($LASTEXITCODE -eq 0) { $HasTauri = $true }
    } catch { $HasTauri = $false }

    if ($HasTauri) {
        Write-Host "==> [5/5] Building NSIS Windows installer via cargo tauri..." -ForegroundColor Cyan
        $NsisDir = Join-Path $RootDir "target\release\bundle\nsis"
        # Never ship a stale installer from an earlier run.
        if (Test-Path $NsisDir) { Remove-Item -Recurse -Force $NsisDir }
        # Step 1 already built app\ui\dist; skip tauri's beforeBuildCommand, whose relative
        # `--prefix ../ui` depends on the directory tauri-cli resolves as the frontend root.
        $ConfOverride = Join-Path $env:TEMP "rdhub-tauri-override.json"
        '{"build":{"beforeBuildCommand":""}}' | Set-Content -Encoding ASCII $ConfOverride
        Push-Location (Join-Path $RootDir "app\src-tauri")
        try {
            Invoke-Checked "cargo tauri build" { cargo tauri build --bundles nsis --config $ConfOverride }
        } finally {
            Pop-Location
        }
        if (Test-Path $NsisDir) {
            Get-ChildItem -Path $NsisDir -Filter "*.exe" | ForEach-Object {
                $Dest = Join-Path $OutDir $_.Name
                Copy-Item $_.FullName $Dest -Force
                $Artifacts += $Dest
            }
        }
    } else {
        Write-Host "==> [5/5] cargo-tauri not installed; skipped NSIS installer (portable ZIP + install-windows.ps1 ready)." -ForegroundColor Yellow
        Write-Host "    To also build setup.exe, run: cargo install tauri-cli --version ^2" -ForegroundColor DarkGray
    }
}

$SumsPath = Join-Path $OutDir "SHA256SUMS.txt"
$SumLines = foreach ($f in $Artifacts) {
    $h = (Get-FileHash -Path $f -Algorithm SHA256).Hash.ToLowerInvariant()
    "$h  $(Split-Path $f -Leaf)"
}
$SumLines | Set-Content -Encoding UTF8 $SumsPath

Write-Host "`nBuild complete! Artifacts in ${OutDir}:" -ForegroundColor Green
$SumLines | ForEach-Object { Write-Host "  $_" }
