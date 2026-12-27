# RD Agent Hub

> **Beta · 目前只有 Mac 版（Apple 芯片）。** 可能不稳定，功能和界面也会调整。Windows 和 Linux 的代码在仓库里，但没有发布，也没有完整测试。
>
> **Beta · Mac only for now (Apple silicon).** It may be unstable, and features and screens may change. Windows and Linux code is in the repository but is neither released nor fully tested.

Lightweight menu-bar companion app for the Mac that drives locally installed AI coding agents (Codex, Claude Code, pi, Antigravity, DSH, WorkBuddy) for **RemoteDesktop AI Workbench** over direct LAN or virtual network (TLS 1.3 mTLS, WebSocket v2).

- Single Rust + Tauri 2 process, no bundled Node runtime.
- Drives only programs already installed and signed in by you on this computer.
- Never reads, copies, or forwards agent login credentials, and never routes through any cloud relay.
- MIT licensed.

## Workspace Layout

- `crates/hub-proto` — Hub Protocol v2 types (`serde` + `schemars`) and schema generator (`schema/hub-v2.schema.json`, `schema/hub-v2.d.ts`)
- `crates/hub-adapters` — `HarnessAdapter` / `LiveSession` traits, tool classification, process & line-protocol utilities, agent adapters, and dev-only Echo adapter
- `crates/hub-core` — Runtime, PKI, pairing, mTLS WebSocket server, session registry, Git/worktree/checkpoints, file service, quota, spectate, mDNS
- `crates/hub-texthelper` — Free Remote Text Input Helper module
- `crates/hub-cli` — CLI (`doctor`, `status`, `pair`, `smoke`, `record`, `export-diagnostics`)
- `app/src-tauri` & `app/ui` — Tauri 2 tray shell and Svelte 5 + TypeScript popover panel

## Documentation

- [Optional Skydive controls on macOS](docs/SKYDIVE.md) — local opt-in, text, system pointer and voice routing

- [Installation & SHA-256 Verification](docs/INSTALL.md) — macOS setup, checksum verification, first launch of an app without an Apple certificate, and the Accessibility permission
- [Windows build, install & test](docs/WINDOWS_BUILD.md) — prerequisites, one-command build/package/install, manual checks and known gaps
- [Troubleshooting](docs/TROUBLESHOOTING.md) — port `9450` conflicts, LAN / Tailscale / EasyTier firewall rules, harness `PATH` / login recovery, TextHelper reason codes, and sanitized diagnostics export
- [Security Policy](SECURITY.md) — trust boundaries, credential non-access invariant, release verification, and vulnerability reporting
