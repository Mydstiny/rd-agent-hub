# Installing RD Agent Hub

RD Agent Hub is a lightweight menu-bar / system-tray companion app (single Rust + Tauri 2 binary, no bundled Node runtime) for **macOS**, **Windows**, and **Linux**.

## 1. Download & Verify SHA-256

Download the installer matching your operating system and CPU architecture from the official GitHub Releases page (or the Gitee mirror), along with `SHA256SUMS.txt`.

Always verify the downloaded file's SHA-256 checksum before installing:

### macOS
```sh
shasum -a 256 RD-Agent-Hub_*.dmg
grep "$(shasum -a 256 RD-Agent-Hub_*.dmg | awk '{print $1}')" SHA256SUMS.txt
```

### Windows (PowerShell)
```powershell
Get-FileHash .\RD-Agent-Hub_*_x64-setup.exe -Algorithm SHA256
```
Compare the output hash (case-insensitive) against the matching line in `SHA256SUMS.txt`.

### Linux
```sh
sha256sum -c --ignore-missing SHA256SUMS.txt
```

---

## 2. Platform Installation & Unsigned App Guidance

RD Agent Hub is an open-source MIT project distributed without paid Apple Developer ID or Windows Authenticode code-signing certificates. Because of this, macOS Gatekeeper and Windows SmartScreen will display an unrecognized-developer warning on first launch. Always verify the SHA-256 checksum above before allowing execution.

### macOS (`dmg` — Apple Silicon `arm64` / Intel `x64`)

1. Open `RD-Agent-Hub_<version>_<arch>.dmg` and drag **RD Agent Hub.app** into `/Applications` (you can also build it locally with `bash tools/package-macos-dmg.sh`).
2. On first launch, macOS Gatekeeper may block the app ("unidentified developer" or "cannot be verified"):
   - Open **System Settings → Privacy & Security**, scroll to the Security section, and click **Open Anyway** next to **RD Agent Hub**.
   - Alternatively, remove the quarantine attribute from Terminal after verifying the SHA-256 checksum:
     ```sh
     xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"
     ```
3. When macOS asks whether **RD Agent Hub** may accept incoming network connections, click **Allow** so paired HarmonyOS devices on your LAN or virtual network can reach port `9450`.
4. To keep RD Agent Hub quietly running in the menu bar after every reboot without popping open a window, enable **Launch silently at login** (`开机静默启动`) in Onboarding Step 4 or **Settings**.

#### macOS Accessibility Permission (for Remote Text Input Helper)

The optional **Remote Text Input Helper** (`hub-texthelper`) reads only focused-control editability, password flag, and bounding/caret geometry (never field text or window titles) using macOS Accessibility APIs:

1. Open **System Settings → Privacy & Security → Accessibility**.
2. Click `+` (or toggle on) **RD Agent Hub**.
3. You can also click the permission prompt link inside the RD Agent Hub tray popover (**Modules → Text Input Helper → Open Accessibility Settings**).
4. Note: Because the app is not notarized with a paid Apple Developer ID, updating to a newer version signed with a different ad-hoc identity may require toggling the Accessibility permission off and back on once after updating.

### Windows (`setup.exe` NSIS installer or portable package — `x64` / `arm64`)

1. Run the downloaded installer (`setup.exe`) after verifying its SHA-256 hash — or build & package directly from source on Windows with:
   ```powershell
   powershell -ExecutionPolicy Bypass -File tools\package-windows.ps1
   powershell -ExecutionPolicy Bypass -File tools\install-windows.ps1 -Autostart -AllowFirewall
   ```
2. If **Windows Defender SmartScreen** shows *"Windows protected your PC"*:
   - Click **More info**.
   - Verify the executable filename matches the verified download, then click **Run anyway**.
3. On first run, when **Windows Defender Firewall** prompts for network access, allow **Private networks** (LAN / virtual networks such as Tailscale or EasyTier). Do not expose port `9450` to untrusted public networks.
4. Enabling **Launch silently at login** (`开机静默启动`) registers `rd-agent-hub-app.exe --silent` in the current user's login startup so it stays unobtrusively in the system tray.

### Linux (`deb` / `AppImage` — `x64` / `arm64`)

#### Debian / Ubuntu (`.deb`)
```sh
sudo apt install ./rd-agent-hub_*_amd64.deb
```
The `.deb` package declares `libayatana-appindicator3-1` for system tray integration.

#### AppImage
```sh
chmod +x RD-Agent-Hub_*.AppImage
./RD-Agent-Hub_*.AppImage
```

#### GNOME & Tray Notes
- On **GNOME**, install and enable the **AppIndicator and KStatusNotifierItem Support** extension (`gnome-shell-extension-appindicator`) so the tray icon appears in the top bar.
- If no system tray host is detected, RD Agent Hub opens its panel as a regular desktop window automatically.
- **Text Input Helper on Linux** supports **X11** sessions with AT-SPI2 enabled. Wayland sessions report `unsupported` by design.

---

## 3. First-Run Setup

On first launch, the 4-step onboarding popover guides you through:

1. **Overview** — Explains that RD Agent Hub drives only locally installed, user-authenticated coding agents and never reads agent credentials or routes through a cloud relay.
2. **Detected Harnesses** — Lists locally detected CLIs (`codex`, `claude`, `pi`, `agy`, `dsh`) and their login/version status.
3. **Allowed Roots** — Choose at least one local project root directory that paired mobile devices are permitted to browse and work in.
4. **Pair Device** — Displays a 120-second QR code and pairing link for **RemoteDesktop AI Workbench** (with 6-digit SAS verification).

Once paired, you can manage permissions, devices, and agent toggles directly from the tray popover or inspect status via `hub-cli doctor` and `hub-cli status`.
