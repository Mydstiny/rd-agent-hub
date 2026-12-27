# 安装 RD Agent Hub · Installing RD Agent Hub

[中文](#中文) · [English](#english)

> **Beta · 目前只有 Mac 版（Apple 芯片）。** 可能不稳定，功能和界面也会调整。Windows 与 Linux 版还没有发布。
>
> **Beta · Mac only for now (Apple silicon).** It may be unstable, and features and screens may change. There is no Windows or Linux release yet.

RD Agent Hub 是免费、开源（MIT）的 Mac 菜单栏应用（单个 Rust + Tauri 2 程序，不捆绑 Node 运行时）。它只驱动你在本机已安装、已登录的编程 AI，从不读取、保存或转发这些工具的登录凭据，也不经过云端中转。

RD Agent Hub is a free, open-source (MIT) menu-bar app for the Mac (a single Rust + Tauri 2 binary, no bundled Node runtime). It only drives coding AIs you have already installed and signed in to, never reads, stores or forwards their credentials, and never uses a cloud relay.

---

## 中文

### 1. 下载并校验

从 [GitHub Releases](https://github.com/Mydstiny/rd-agent-hub/releases) 下载最新的 DMG，以及同一页的 `SHA256SUMS`。安装前先校验：

```sh
shasum -a 256 RD-Agent-Hub_*.dmg            # 与 SHA256SUMS 中的值对比
```

### 2. macOS（`RD-Agent-Hub_<版本>_arm64.dmg`）

1. 打开 DMG，把左边的 **RD Agent Hub** 拖到右边的 **Applications（应用程序）**。替换旧版本时，配对设备和设置会保留（数据在 `~/Library/Application Support/RD Agent Hub`）。
2. **第一次打开（未签名应用）**：本项目没有付费的 Apple 开发者签名，macOS 会提示“无法验证开发者”。
   - 先在「应用程序」里双击打开一次，出现提示后点「完成」；
   - 打开 **系统设置 → 隐私与安全性**，滑到底部，点 RD Agent Hub 旁的 **仍要打开**，输入密码确认；
   - 或在确认 SHA-256 后，在终端运行：
     ```sh
     xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"
     ```
   - 以后从网上下载新版本时，可能需要再放行一次。
3. **网络权限**：macOS 询问“是否允许 RD Agent Hub 接受传入网络连接”或“查找本地网络上的设备”时，点 **允许**，鸿蒙设备才能通过局域网或虚拟组网连到端口 `9450`。
4. **开机时静默启动**：在首次引导第 5 步或 **设置 → 开机时静默启动** 中开启。开启后每次登录只在菜单栏运行，不弹出窗口；它登记为「系统设置 → 通用 → 登录项」中的一个登录项（LaunchAgent，参数 `--silent`），也可以在那里关闭。
5. **文字输入助手（可选）**：需要 **系统设置 → 隐私与安全性 → 辅助功能** 中勾选 RD Agent Hub。它只读取焦点控件是否可编辑、是否为密码框以及光标位置，从不读取文字内容。发布的安装包一直用同一个自签名证书，更新后这个权限会保留；自己编译的版本每次签名不同，更新后要重新授权。

从源码构建 DMG：

```sh
bash tools/package-macos-dmg.sh          # 输出 target/release/bundle/dmg/RD-Agent-Hub_<版本>_<架构>.dmg 和 SHA256SUMS
SKIP_FINDER=1 bash tools/package-macos-dmg.sh   # 无法控制 Finder 时（CI/沙盒）跳过窗口布局
```

### 3. Windows 与 Linux

还没有发布安装包。代码可以自行编译，但没有完整测试：Windows 见 [WINDOWS_BUILD.md](WINDOWS_BUILD.md)。

### 4. 首次设置（6 步）

1. **欢迎**：说明数据只走局域网 / 虚拟组网直连，并附未签名应用的放行方法。
2. **本机编程 AI**：列出检测到的 Codex、Claude Code、pi、DSH、Antigravity、WorkBuddy 及版本。WorkBuddy 需要在 Hub 里单独登录一次：展开它那一行，点「登录」。
3. **项目目录**：至少允许 1 个目录，远程设备只能在这些目录里工作。
4. **网络与权限**：显示端口 `9450` 是否在监听、系统防火墙状态；macOS 上可选开启文字输入助手并跳转到辅助功能设置。
5. **开机时静默启动**：一键开启登录项。
6. **配对**：用鸿蒙端 RemoteDesktop 扫描 120 秒有效的二维码（带 6 位核对码确认）。

之后随时点菜单栏图标打开面板；在 Finder 里再次打开应用也会弹出面板，而不是启动第二个实例。命令行可用 `hub-cli doctor` 和 `hub-cli status` 检查状态。

---

## English

### 1. Download and verify

Download the newest DMG and the `SHA256SUMS` next to it from [GitHub Releases](https://github.com/Mydstiny/rd-agent-hub/releases), and compare the checksum before installing: `shasum -a 256 RD-Agent-Hub_*.dmg`.

### 2. macOS (`RD-Agent-Hub_<version>_arm64.dmg`)

1. Open the DMG and drag **RD Agent Hub** onto **Applications**. Replacing an older copy keeps paired devices and settings (stored in `~/Library/Application Support/RD Agent Hub`).
2. **First launch (unsigned app)**: there is no paid Apple Developer ID, so macOS says it cannot verify the developer.
   - Double-click the app once and click **Done** on the warning.
   - Open **System Settings → Privacy & Security**, scroll down and click **Open Anyway** next to RD Agent Hub, then confirm with your password.
   - Or, after checking the SHA-256, run `xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"` in Terminal.
   - You may need to do this again after each update.
3. **Network**: when macOS asks whether RD Agent Hub may accept incoming connections or find devices on your local network, click **Allow** so paired HarmonyOS devices can reach port `9450`.
4. **Start silently at login**: turn it on in onboarding step 5 or **Settings → Start silently at login**. The app then starts in the menu bar only, with no window, at every login. It is a LaunchAgent (`--silent`) listed in **System Settings → General → Login Items**, where you can also turn it off.
5. **Text input helper (optional)** needs **System Settings → Privacy & Security → Accessibility**. It only reads whether the focused control is editable, whether it is a password field and where the caret is, never the text. Released packages always carry the same self-signed certificate, so the permission survives updates; a copy you build yourself has to be allowed again.

Build the DMG from source with `bash tools/package-macos-dmg.sh` (add `SKIP_FINDER=1` where Finder cannot be scripted).

### 3. Windows and Linux

Nothing is released yet. The code can be built but is not fully tested; for Windows see [WINDOWS_BUILD.md](WINDOWS_BUILD.md).

### 4. First-run setup (6 steps)

Welcome (with the unsigned-app guidance) → detected coding AIs (WorkBuddy needs one separate sign-in: expand its row in the panel and click **Sign in**) → allowed project folders → network status, firewall check and the optional Accessibility helper → start silently at login → scan the 120-second QR code in RemoteDesktop on HarmonyOS (confirmed with a 6-digit code).

Afterwards click the menu-bar icon to open the panel. Opening the app again from Finder shows the panel instead of starting a second copy. `hub-cli doctor` and `hub-cli status` report the state from a terminal.
