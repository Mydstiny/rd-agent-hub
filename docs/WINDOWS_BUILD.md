# Windows: build, install and test · Windows 构建、安装与测试

This page is for a session working directly on a Windows 10/11 PC. Everything below has been
prepared and reviewed on macOS but **has not yet been compiled or run on Windows** (no
`x86_64-pc-windows-msvc` toolchain on the Mac). Treat the first build as the real check.

本页面向直接在 Windows 10/11 电脑上工作的会话。以下内容在 macOS 上准备并做过代码审查，但**还没有在
Windows 上编译或运行过**，第一次构建就是真正的验证。

## 1. Prerequisites · 环境准备

| Tool | Version | Install |
| --- | --- | --- |
| Visual Studio 2022 Build Tools | "Desktop development with C++" workload (MSVC v143 + Windows 10/11 SDK) | `winget install Microsoft.VisualStudio.2022.BuildTools` then add the workload in the installer |
| Rust | stable ≥ 1.88 (edition 2024; the Mac uses 1.100), target `x86_64-pc-windows-msvc` (or `aarch64-pc-windows-msvc` on ARM PCs) | `winget install Rustlang.Rustup`, then `rustup default stable` |
| Node.js | 22 LTS or newer (npm included) | `winget install OpenJS.NodeJS.LTS` |
| WebView2 Runtime | Evergreen (preinstalled on Windows 11 and current Windows 10) | `winget install Microsoft.EdgeWebView2Runtime` if missing |
| Tauri CLI (optional, for `setup.exe`) | 2.x | `cargo install tauri-cli --version "^2" --locked` |
| Git | any | `winget install Git.Git` |

`ring`, `rusqlite` (bundled SQLite) and `zstd` compile C code, so the MSVC Build Tools are
required even for `cargo check`. Open **"Developer PowerShell for VS 2022"** (or run
`vcvars64.bat`) if `cl.exe` is not on PATH.

Allow local scripts once per user: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`
(or prefix each script with `powershell -ExecutionPolicy Bypass -File`).

## 2. One-command build, package and install · 一键构建、打包、安装

```powershell
git clone <repo> rd-agent-hub; cd rd-agent-hub
git checkout codex/ai-remote-overhaul

# Gates + release build + portable ZIP (+ NSIS setup.exe when tauri-cli is installed)
powershell -ExecutionPolicy Bypass -File tools\package-windows.ps1

# Install for the current user, enable silent start at login, add the private-network
# firewall rule for TCP 9450 (asks for UAC once), then launch into the tray
powershell -ExecutionPolicy Bypass -File target\release\bundle\windows-dist\RD-Agent-Hub_0.1.1_x64\install-windows.ps1 -Autostart -AllowFirewall
```

Outputs in `target\release\bundle\windows-dist\`:

- `RD-Agent-Hub_<version>_<arch>-portable.zip` — exe, `hub-cli.exe`, `install-windows.ps1`, guide
- `RD-Agent-Hub_<version>_<arch>-setup.exe` — NSIS per-user installer (only with tauri-cli)
- `SHA256SUMS.txt`

`package-windows.ps1 -SkipTests` skips `cargo test`; `-SkipNsis` skips the installer.
Uninstall the script install with `install-windows.ps1 -Uninstall` (data in
`%APPDATA%\RD Agent Hub` is kept).

### Gates to run before calling it done · 交付前必须通过

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --features hub-core/dev-echo -- -D warnings
cargo test --workspace
cargo run -p hub-proto --bin gen_schema -- --check
npm --prefix app/ui run check
```

(`tools/check-no-credentials.sh` needs Git Bash: `bash tools/check-no-credentials.sh`.)

## 3. What to verify by hand · 手动验证清单

1. **Tray and popover**: tray icon appears; left click opens the popover just above the
   taskbar near the icon, with Acrylic (Windows 11) or Mica behind it; clicking elsewhere
   closes it with the fade. Try the taskbar at the bottom, left and top, 150% scaling and two
   monitors.
2. **No console flashes** in the release build when the Hub probes harnesses or writes
   private files (see known gaps).
3. **Harness detection**: Codex / Claude Code / pi installed through npm (`.cmd` shims in
   `%APPDATA%\npm`) and native installers are found with versions in onboarding step 2.
4. **Silent login start**: toggle Settings → 开机时静默启动 / Start silently at login on,
   then `reg query HKCU\Software\Microsoft\Windows\CurrentVersion\Run /v "RD Agent Hub"`
   must show `"C:\...\rd-agent-hub-app.exe" --silent` **with quotes**. Sign out and in:
   only the tray icon appears, no window. Turn it off in Task Manager → Startup apps and
   reopen the panel: the toggle must show off.
5. **Second launch**: with the Hub running, start it again from the Start menu → the
   existing popover opens; no second tray icon.
6. **Firewall**: `netsh advfirewall firewall show rule name="RD Agent Hub (TCP 9450 Private)"`
   lists the rule; `Test-NetConnection <pc-ip> -Port 9450` from another LAN machine succeeds;
   onboarding step 4's 防火墙自检 reports the state.
7. **Pairing**: pair the HarmonyOS Pad via QR; run a Codex / Claude Code session from the
   Pad; closing the Hub (tray → Quit) or Task Manager "End task" also ends the agent process
   tree (job object).
8. **ACL**: `icacls "%APPDATA%\RD Agent Hub\pki"` shows only the current user, SYSTEM and
   Administrators.
9. **IPC**: `hub-cli status` and `hub-cli doctor` talk to the running Hub.
10. **Text helper**: caret rectangle in Notepad and Edge; the lock screen reports "locked".

## 4. Known gaps · 已知缺口

- **Never compiled on Windows.** A Windows code review fixed four likely compile errors
  (windows-sys `Win32_Security`, `windows` 0.62 `BOOL`/`HANDLE`/`DESKTOP_CONTROL_FLAGS`
  in `crates/hub-texthelper/src/windows.rs`) and gated unix-only imports; more may surface.
- **Console windows**: several child processes (`git`, `whoami`/`icacls` in
  `crates/hub-core/src/paths.rs`, harness `--version` probes in `probe.rs`/`common.rs`,
  adapter spawns in `claude.rs`, `agy.rs`, `dsh.rs`, `pi.rs`) are spawned without
  `CREATE_NO_WINDOW` (0x08000000) and may flash a console in the release build. Fix with one
  shared spawn helper; cache `current_windows_principal()` in a `OnceLock`.
- **Localized Windows**: the ACL check in `paths.rs` matches English group names
  (`Everyone`, `BUILTIN\Users`); use SIDs (`*S-1-1-0`, `*S-1-5-32-545`, `*S-1-5-11`). The
  `netsh` firewall probe reports "unknown" on non-English systems.
- **Window material**: Tauri's `set_effects` does not return the vibrancy error, so the
  Mica fallback after Acrylic never runs; the UI is told "acrylic" either way. Windows 10
  1809–21H2 Acrylic can lag while dragging.
- **Interrupting external sessions** (`sessions.rs`, the unix-only signal path) is a no-op on
  Windows.
- A child that starts grandchildren before it is assigned to the job object can escape the
  process-tree kill (low risk).
- If the Hub ever runs elevated, auto-launch writes HKLM's Run key first while the quoting fix
  only rewrites HKCU, which can leave two Run entries.
- NSIS (`setup.exe`) and `install-windows.ps1` both install into
  `%LOCALAPPDATA%\RD Agent Hub`; pick one per machine.
- Tauri NSIS `beforeBuildCommand` is bypassed by `package-windows.ps1` (the UI is built in
  step 1); a bare `cargo tauri build` from `app\src-tauri` may resolve `../ui` differently.
