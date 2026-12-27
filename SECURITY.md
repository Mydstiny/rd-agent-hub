# Security Policy

## Scope and Trust Model

RD Agent Hub exposes local AI coding agents on this computer to explicitly paired RemoteDesktop devices over LAN or virtual networks using TLS 1.3 mutual authentication (ECDSA P-256).

### Hard Boundaries

1. **No account/credential access**: RD Agent Hub never reads, copies, stores, or transmits login credentials of any coding agent, and never calls undocumented vendor account APIs. For WorkBuddy, whose desktop login is deliberately left alone, the user can start a separate sign-in from the Hub's own window; WorkBuddy's bundled CLI then writes its credential file to `workbuddy/auth.info` in the Hub's data directory (folder readable by the user only). The Hub checks only whether that file exists and changed, never its contents, and no paired device can start or observe the sign-in.
2. **Local data protection**: Session caches, logs, and private keys stored in the Hub data directory are restricted to the current OS user (`0700`/`0600` on POSIX, current-user-only ACL on Windows). Note that SQLite caches conversation content at the same protection level as each agent's own local session files.
3. **Network boundary**: Only loopback, RFC 1918 private IPv4, CGNAT (`100.64.0.0/10`), and IPv6 ULA (`fc00::/7`) peers are accepted. Requests carrying browser `Origin` or `Sec-Fetch-Site` headers are rejected.
4. **Out of scope**: Local administrators or malware already running on the host machine, high-risk actions explicitly approved by the user, vulnerabilities within the underlying coding agents themselves, and data sent by those agents to their configured model providers.

## Release Artifact Verification

Every tagged release publishes a `SHA256SUMS.txt` manifest alongside platform installers. Because installers are distributed without paid Apple Developer ID or Windows Authenticode certificates, always verify the SHA-256 checksum of any downloaded artifact before allowing Gatekeeper or SmartScreen to run it. See [docs/INSTALL.md](docs/INSTALL.md) for platform-specific verification commands.

## Reporting a Vulnerability

If you discover a security vulnerability in RD Agent Hub (such as path traversal, mTLS/pairing bypass, credential leakage, or TextHelper text disclosure):

1. **Do not** open a public issue with exploit details.
2. Use GitHub's **Private Vulnerability Reporting** (Security Advisories) on the repository (`https://github.com/Mydstiny/rd-agent-hub/security/advisories/new`), or contact the maintainers privately.
3. Include reproduction steps, affected version/platform, and any sanitized `hub-cli export-diagnostics` output if relevant. Never attach private keys, certificates, or agent credentials.
