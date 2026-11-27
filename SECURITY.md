# Security Policy

## Scope and Trust Model

RD Agent Hub exposes local AI coding agents on this computer to explicitly paired RemoteDesktop devices over LAN or virtual networks using TLS 1.3 mutual authentication (ECDSA P-256).

### Hard Boundaries

1. **No account/credential access**: RD Agent Hub never reads, copies, stores, or transmits login credentials of any coding agent, and never calls undocumented vendor account APIs.
2. **Local data protection**: Session caches, logs, and private keys stored in the Hub data directory are restricted to the current OS user (`0700`/`0600` on POSIX, current-user-only ACL on Windows). Note that SQLite caches conversation content at the same protection level as each agent's own local session files.
3. **Network boundary**: Only loopback, RFC 1918 private IPv4, CGNAT (`100.64.0.0/10`), and IPv6 ULA (`fc00::/7`) peers are accepted. Requests carrying browser `Origin` or `Sec-Fetch-Site` headers are rejected.
4. **Out of scope**: Local administrators or malware already running on the host machine, high-risk actions explicitly approved by the user, vulnerabilities within the underlying coding agents themselves, and data sent by those agents to their configured model providers.
