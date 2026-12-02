<#
.SYNOPSIS
  Installs RD Agent Hub for the current Windows user, creates Start Menu shortcut,
  optionally enables silent autostart (--silent) and Private-network TCP 9450 firewall rule, and launches it.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\install-windows.ps1 -Autostart
  powershell -ExecutionPolicy Bypass -File .\install-windows.ps1 -Autostart -AllowFirewall
  powershell -ExecutionPolicy Bypass -File .\install-windows.ps1 -Uninstall
#>
[CmdletBinding()]
param(
    [switch]$Autostart,
    [switch]$AllowFirewall,
    [switch]$Silent,
    [switch]$Uninstall,
    [int]$Port = 9450
)

$ErrorActionPreference = "Stop"
$InstallDir = Join-Path $env:LOCALAPPDATA "RD Agent Hub"
$ExeTarget = Join-Path $InstallDir "rd-agent-hub-app.exe"
$CliTarget = Join-Path $InstallDir "hub-cli.exe"
$RunKeyPath = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Run"
$RunValueName = "RD Agent Hub"
$StartMenuDir = Join-Path $env:APPDATA "Microsoft\Windows\Start Menu\Programs"
$ShortcutPath = Join-Path $StartMenuDir "RD Agent Hub.lnk"

function Stop-RunningHub {
    Get-Process -Name "rd-agent-hub-app" -ErrorAction SilentlyContinue | ForEach-Object {
        try {
            $_.CloseMainWindow() | Out-Null
            Start-Sleep -Milliseconds 300
            if (-not $_.HasExited) { Stop-Process -Id $_.Id -Force }
        } catch {}
    }
}

if ($Uninstall) {
    Write-Host "Uninstalling RD Agent Hub..." -ForegroundColor Yellow
    Stop-RunningHub
    Remove-ItemProperty -Path $RunKeyPath -Name $RunValueName -ErrorAction SilentlyContinue
    if (Test-Path $ShortcutPath) { Remove-Item -Force $ShortcutPath }
    if (Test-Path $InstallDir) { Remove-Item -Recurse -Force $InstallDir }
    Write-Host "RD Agent Hub uninstalled (user data in %APPDATA%\RD Agent Hub preserved)." -ForegroundColor Green
    exit 0
}

# Locate binaries next to this script or inside target\release
$SourceExe = Join-Path $PSScriptRoot "rd-agent-hub-app.exe"
if (-not (Test-Path $SourceExe)) {
    $SourceExe = Join-Path (Split-Path $PSScriptRoot -Parent) "target\release\rd-agent-hub-app.exe"
}
if (-not (Test-Path $SourceExe)) {
    throw "rd-agent-hub-app.exe not found next to install-windows.ps1 or in target\release. Run tools\package-windows.ps1 first."
}
$SourceCli = Join-Path (Split-Path $SourceExe -Parent) "hub-cli.exe"

Write-Host "==> Installing RD Agent Hub into $InstallDir" -ForegroundColor Cyan
Stop-RunningHub
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
Copy-Item $SourceExe $ExeTarget -Force
if (Test-Path $SourceCli) {
    Copy-Item $SourceCli $CliTarget -Force
}

# Create Start Menu shortcut
$Shell = New-Object -ComObject WScript.Shell
$Shortcut = $Shell.CreateShortcut($ShortcutPath)
$Shortcut.TargetPath = $ExeTarget
$Shortcut.WorkingDirectory = $InstallDir
$Shortcut.Description = "RD Agent Hub — RemoteDesktop AI Workbench Companion"
$Shortcut.Save()
Write-Host "  Created Start Menu shortcut: $ShortcutPath"

if ($Autostart) {
    Set-ItemProperty -Path $RunKeyPath -Name $RunValueName -Value "`"$ExeTarget`" --silent"
    Write-Host "  Enabled silent launch at login (--silent)." -ForegroundColor Green
}

if ($AllowFirewall) {
    $IsAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator
    )
    $RuleName = "RD Agent Hub (TCP $Port Private)"
    if ($IsAdmin) {
        netsh advfirewall firewall delete rule name="$RuleName" 2>$null | Out-Null
        netsh advfirewall firewall add rule name="$RuleName" dir=in action=allow protocol=TCP localport=$Port profile=private program="$ExeTarget" | Out-Null
        Write-Host "  Added Windows Firewall Private-network allow rule for TCP :$Port." -ForegroundColor Green
    } else {
        Write-Host "  Requesting elevation to add Windows Firewall Private-network rule for TCP :$Port..." -ForegroundColor Yellow
        # Pass the script as -EncodedCommand: plain -Command strips the quotes around the rule name
        # and program path (both contain spaces / parentheses) before netsh ever sees them.
        $Q = { param($s) "'" + ($s -replace "'", "''") + "'" }
        $Script = "netsh advfirewall firewall delete rule name=$(& $Q $RuleName) | Out-Null; " +
            "netsh advfirewall firewall add rule name=$(& $Q $RuleName) dir=in action=allow protocol=TCP localport=$Port profile=private program=$(& $Q $ExeTarget)"
        $Encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($Script))
        try {
            Start-Process -FilePath "powershell.exe" -Verb RunAs -Wait -ArgumentList "-NoProfile -EncodedCommand $Encoded"
        } catch {
            Write-Host "  Elevation was declined; add the firewall rule later with -AllowFirewall from an admin prompt." -ForegroundColor Yellow
        }
    }
}

Write-Host "==> Launching RD Agent Hub..." -ForegroundColor Cyan
if ($Silent) {
    Start-Process -FilePath $ExeTarget -ArgumentList "--silent"
} else {
    Start-Process -FilePath $ExeTarget
}
Write-Host "Done! RD Agent Hub is now running in the system tray." -ForegroundColor Green
