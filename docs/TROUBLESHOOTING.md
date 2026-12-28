# Troubleshooting RD Agent Hub

## 1. Port `9450` Already in Use

RD Agent Hub listens on TCP port `9450` by default. If another process is bound to `9450`, the tray icon switches to the error indicator and mDNS discovery is disabled until resolved.

### Check what is using port `9450`
- **macOS / Linux**:
  ```sh
  lsof -nP -iTCP:9450 -sTCP:LISTEN
  ```
- **Windows (PowerShell)**:
  ```powershell
  Get-NetTCPConnection -LocalPort 9450 -State Listen | Select-Object LocalAddress, LocalPort, OwningProcess
  ```

### Fix
- Stop the conflicting process, **or**
- Open **RD Agent Hub → Settings → Port**, pick a free port (for example `9451`), and restart the Hub. Paired devices can reconnect after updating the host port or re-scanning discovery.

---

## 2. Firewall & Network Connectivity (LAN / Tailscale / EasyTier)

RD Agent Hub only accepts peer connections from loopback (`127.0.0.0/8`, `::1`), RFC 1918 private LAN (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), CGNAT / virtual mesh (`100.64.0.0/10`, used by Tailscale and EasyTier), and IPv6 ULA (`fc00::/7`). Public internet peers are rejected.

### macOS Firewall
1. Open **System Settings → Network → Firewall → Options**.
2. Ensure **RD Agent Hub** is set to **Allow incoming connections**.
3. If your Mac has multiple interfaces, verify both devices are on the same LAN subnet or the same Tailscale / EasyTier virtual network.

### Windows Firewall
1. Open **Windows Security → Firewall & network protection → Allow an app through firewall**.
2. Ensure **RD Agent Hub** is checked for **Private** networks.
3. For Tailscale / EasyTier virtual adapters, ensure the virtual network profile is set to **Private** (or add an inbound TCP rule for port `9450` scoped to `100.64.0.0/10` / your LAN subnet):
   ```powershell
   New-NetFirewallRule -DisplayName "RD Agent Hub" -Direction Inbound -Protocol TCP -LocalPort 9450 -RemoteAddress LocalSubnet,100.64.0.0/10 -Action Allow
   ```

### Linux Firewall (`ufw` / `firewalld`)
- **`ufw`**:
  ```sh
  sudo ufw allow from 192.168.0.0/16 to any port 9450 proto tcp
  sudo ufw allow from 100.64.0.0/10 to any port 9450 proto tcp
  ```
- **`firewalld`**:
  ```sh
  sudo firewall-cmd --add-rich-rule='rule family="ipv4" source address="100.64.0.0/10" port protocol="tcp" port="9450" accept' --permanent
  sudo firewall-cmd --reload
  ```

### Built-in Self-Test
Open **Settings → Network** inside the tray popover and run the firewall self-check, or run `hub-cli status` to verify listening addresses and rejected-peer counts.

---

## 3. Harness Not Detected, Wrong `PATH`, or `HARNESS_NOT_LOGGED_IN`

RD Agent Hub captures your interactive login shell `PATH` at startup and on **Rescan** (macOS/Linux) so binaries installed via Homebrew, nvm, volta, fnm, mise, or `~/.local/bin` are discovered automatically.

### Harness shows "Not installed"
1. Verify the CLI works in your regular terminal:
   ```sh
   which codex claude pi agy dsh
   ```
   Codex, Claude Code and DSH can also use the engine inside their desktop app: with both installed, the newer one runs unless you pick one under **Conversations from**. Hub 0.1.0 does not do this for DSH; there, enter `/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh` as the path.
2. In the RD Agent Hub tray popover, expand that harness row:
   - Enter the full executable path manually (for example `/opt/homebrew/bin/codex` or `~/.local/bin/agy`), **or**
   - Click **Rescan** to recapture your login shell environment and re-probe all harnesses.
3. Run `hub-cli doctor` from a terminal to inspect detected executable paths, versions, and capabilities.

### Harness shows `HARNESS_NOT_LOGGED_IN`
RD Agent Hub **never** reads, stores, or refreshes agent credentials. Sign in directly in the harness's own CLI on your computer, then click **Rescan** in RD Agent Hub:
- **Codex**: run `codex` (or `codex login`) in Terminal.
- **Claude Code**: expand its row in the popover, click **Sign in** and finish in the browser within 5 minutes (the Hub runs `claude auth login`; a paired device cannot start this). Or run `claude` in Terminal and complete its login flow. With an API key or another provider set for the CLI there is nothing to sign in to. A provider set only in a project's `.claude/settings.json` is not visible to `claude auth status`: the row may say **Not signed in** until the first answered turn, and messages can be sent all the same.
- **pi**: configure your provider inside `pi` locally.
- **Antigravity (`agy`)**: sign in via the Antigravity CLI/IDE on this computer.
- **DSH**: sign in / configure your provider via `dsh` locally.
- **WorkBuddy**: use **Sign in** in the Hub popover (see below).

### A usage card has no plan or windows
The Hub reports why in `Quota.reason`:
- `not_logged_in` — the harness CLI on this computer has no sign-in. For Claude Code, `claude auth status` run in Terminal must say `"loggedIn": true`.
- `no_plan_limits` — signed in with an API key or a third-party provider; plan windows do not apply.
- `needs_run` — the harness only reports limits while a turn runs (start one turn).
- `probe_failed` — the CLI could not be asked (not installed, timed out).

Claude Code's plan and windows come from the CLI's own `/usage` data (a `get_usage` control request, no prompt sent, refreshed at most every 2 minutes).

### Antigravity conversations started in the desktop app
`agy acp` cannot load or resume a conversation owned by the Antigravity desktop app. The Hub lists those conversations, shows them as running while Antigravity works on them, and shows their history and subagents from Antigravity's local transcript, but sending a message to one returns `CAPABILITY_UNAVAILABLE` (`data.cap = "resume_antigravity_app_session"`). Continue such a conversation in Antigravity itself, or start a new one from the device.

### WorkBuddy
The Hub runs the CLI bundled inside the WorkBuddy desktop app (`WorkBuddy.app` in `/Applications` or `~/Applications`; `%LOCALAPPDATA%\Programs\WorkBuddy` on Windows). No separate CLI or Node.js install is needed; if the app lives elsewhere, enter the path of the app's executable in the harness row.

- **Not signed in**: the desktop app encrypts its own login and the Hub does not touch it, so the Hub needs a sign-in of its own even when the app is signed in. Expand the WorkBuddy row in the popover, click **Sign in** and finish in the browser within 5 minutes. A paired device cannot start this. The credential file is written by WorkBuddy's CLI to `workbuddy/auth.info` in the Hub's data directory (folder readable by you only); delete that file to sign the Hub out.
- **Signed in, but every turn says it is not**: the service refused the stored sign-in. The row changes to **Not signed in** at the next detection; sign in again.
- Sessions are shared with the desktop app (`~/.workbuddy/projects`). A session the app is working on right now can only be watched.
- Not available: fork, rename, rewind, archive, plan limits.

---

## 4. Remote Text Input Helper (`hub-texthelper`) Issues

- **Reason `denied` (macOS)**: Grant Accessibility permission in **System Settings → Privacy & Security → Accessibility** for **RD Agent Hub** (if already checked after an app update, uncheck and re-check it).
- **Reason `screen_locked` / `locked`**: Unlock the host desktop screen; TextHelper intentionally blocks snapshots while the login window or lock screen is active.
- **Reason `unsupported`**:
  - On **macOS**, mixed-DPI multi-monitor arrangements whose backing scale factors differ by more than `0.001` are rejected to avoid overlapping coordinate projections. Use matching display scales or bind a uniform display layout.
  - On **Linux**, only **X11** sessions with AT-SPI2 are supported; Wayland returns `unsupported`.
- **Reason `TEXT_BINDING_PENDING`**: Look at the host RD Agent Hub tray popover and approve the pending display binding card within 120 seconds.

---

## 5. Exporting Diagnostics

When reporting an issue, export a sanitized diagnostics bundle instead of manually copying files from the data directory:

- **Tray Popover**: Click **Export Diagnostics** at the bottom of the popover.
- **CLI**:
  ```sh
  hub-cli export-diagnostics ~/Downloads/rd-agent-hub-diagnostics.json
  ```

### What Is Included & Excluded
- **Included**: OS/Hub version, `hub-cli doctor` harness probe summary, listening status, paired device count, SQLite table row counts, and the last 3 days of sanitized `hub.log*` files (paths, tokens, fingerprints, and SAS codes redacted).
- **Never Included**: Conversation contents, SQLite database files, attachment blobs, private keys, client certificates, environment variable values, or agent credentials.
