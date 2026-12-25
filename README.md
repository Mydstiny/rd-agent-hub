# RD Agent Hub

Lightweight menu-bar / system-tray companion app (macOS, Windows, Linux) that drives locally installed AI coding agents (Codex, Claude Code, pi, Antigravity, DSH, WorkBuddy) for **RemoteDesktop AI Workbench** over direct LAN or virtual network (TLS 1.3 mTLS, WebSocket v2).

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

- [Installation & SHA-256 Verification](docs/INSTALL.md) — macOS, Windows, and Linux setup, checksum verification, Gatekeeper / SmartScreen unsigned app guidance, and macOS Accessibility permission for TextHelper
- [Windows build, install & test](docs/WINDOWS_BUILD.md) — prerequisites, one-command build/package/install, manual checks and known gaps
- [Troubleshooting](docs/TROUBLESHOOTING.md) — port `9450` conflicts, LAN / Tailscale / EasyTier firewall rules, harness `PATH` / login recovery, TextHelper reason codes, and sanitized diagnostics export
- [Security Policy](SECURITY.md) — trust boundaries, credential non-access invariant, release verification, and vulnerability reporting
