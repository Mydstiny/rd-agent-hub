use crate::error::{HubError, HubResult};
use crate::paths::HubPaths;
use crate::runtime::HubRuntime;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;

const IPC_MAX_LINE_BYTES: usize = 64 * 1024;
const IPC_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Exclusive single-instance lock guarding a Hub data directory (`hub.lock`).
/// Released automatically when dropped or when the owning process exits.
pub struct InstanceLock {
    _file: File,
}

impl InstanceLock {
    /// Attempts to acquire an exclusive non-blocking lock on `paths.lock_file()`.
    /// Returns `HubError::AlreadyRunning` if another live instance holds the lock.
    pub fn try_acquire(paths: &HubPaths) -> HubResult<Self> {
        let lock_path = paths.lock_file();
        let file = open_lock_file(&lock_path, true)?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(HubError::AlreadyRunning {
                path: paths.root().to_path_buf(),
            }),
            Err(TryLockError::Error(io)) => Err(HubError::Io(io)),
        }
    }

    /// Returns `true` if another live process currently holds the exclusive lock.
    pub fn is_held(paths: &HubPaths) -> bool {
        let lock_path = paths.lock_file();
        if !lock_path.exists() {
            return false;
        }
        let Ok(file) = open_lock_file(&lock_path, false) else {
            return false;
        };
        matches!(file.try_lock(), Err(TryLockError::WouldBlock))
    }
}

fn open_lock_file(path: &std::path::Path, create: bool) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(create);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcRequest {
    pub cmd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IpcResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub struct RunningIpcServer {
    endpoint_path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl RunningIpcServer {
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
        let _ = fs::remove_file(&self.endpoint_path);
    }
}

impl Drop for RunningIpcServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.join_handle.take() {
            handle.abort();
        }
        let _ = fs::remove_file(&self.endpoint_path);
    }
}

async fn handle_ipc_command(rt: &HubRuntime, cmd: &str) -> HubResult<Value> {
    match cmd {
        "status" => {
            let cfg = rt.config.read().unwrap().clone();
            let devices = rt.db.list_devices()?;
            let sessions = rt.db.list_sessions()?;
            let roots = rt.db.list_roots()?;
            let active_connections = rt.active_connection_count();
            let managed_sessions = rt.managed_session_count().await;
            Ok(json!({
                "running": true,
                "version": env!("CARGO_PKG_VERSION"),
                "protocol": hub_proto::PROTOCOL_VERSION,
                "instance": rt.pki.instance_id(),
                "serverName": rt.pki.server_name(),
                "port": rt.current_port(),
                "paused": cfg.paused,
                "discoveryPairing": cfg.discovery_pairing,
                "activeDevices": devices.iter().filter(|d| !d.revoked).count(),
                "totalDevices": devices.len(),
                "activeConnections": active_connections,
                "managedSessions": managed_sessions,
                "sessions": sessions.len(),
                "roots": roots,
                "addresses": rt.advertised_addresses(),
            }))
        }
        "doctor" => {
            let reports = rt.doctor_reports();
            let devices = rt.db.list_devices()?;
            let roots = rt.db.list_roots()?;
            let tables = rt.db.table_names()?;
            let hub_info = rt.build_hub_info(None);
            Ok(json!({
                "running": true,
                "version": env!("CARGO_PKG_VERSION"),
                "protocol": hub_proto::PROTOCOL_VERSION,
                "instance": rt.pki.instance_id(),
                "serverName": rt.pki.server_name(),
                "caFingerprint": rt.pki.ca_fingerprint_b64url(),
                "dataDir": rt.paths.root().to_string_lossy(),
                "port": rt.current_port(),
                "os": hub_info.os,
                "ghAvailable": hub_info.features.gh,
                "addresses": hub_info.addresses,
                "rootsCount": roots.len(),
                "pairedDevicesCount": devices.iter().filter(|d| !d.revoked).count(),
                "schemaVersion": rt.db.schema_version()?,
                "tableCount": tables.len(),
                "journalMode": rt.db.journal_mode()?,
                "harnesses": reports,
            }))
        }
        "storage" => Ok(serde_json::to_value(rt.storage_stats()?)?),
        "export-diagnostics" => Ok(serde_json::to_value(rt.build_diagnostic_bundle()?)?),
        other => Err(HubError::protocol(
            hub_proto::ErrorCode::BadRequest,
            format!("unknown IPC command: {other}"),
        )),
    }
}

async fn read_bounded_line<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> std::io::Result<String> {
    let mut raw = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            break;
        }
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            if raw.len() + pos > IPC_MAX_LINE_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "IPC line exceeds limit",
                ));
            }
            raw.extend_from_slice(&buf[..pos]);
            reader.consume(pos + 1);
            break;
        }
        let take = buf.len().min(chunk.len());
        if raw.len() + take > IPC_MAX_LINE_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "IPC line exceeds limit",
            ));
        }
        chunk[..take].copy_from_slice(&buf[..take]);
        raw.extend_from_slice(&chunk[..take]);
        reader.consume(take);
    }
    String::from_utf8(raw).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

async fn serve_ipc_stream<S>(stream: S, rt: Arc<HubRuntime>, expected_token: Option<String>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (rd, mut wr) = tokio::io::split(stream);
    let mut reader = BufReader::new(rd);
    let line = match tokio::time::timeout(IPC_IO_TIMEOUT, read_bounded_line(&mut reader)).await {
        Ok(Ok(l)) if !l.trim().is_empty() => l,
        _ => return,
    };

    let resp = match serde_json::from_str::<IpcRequest>(&line) {
        Ok(req) => {
            if let Some(ref tok) = expected_token
                && req.token.as_deref() != Some(tok.as_str())
            {
                IpcResponse {
                    ok: false,
                    data: None,
                    error: Some("unauthorized IPC request".to_string()),
                }
            } else {
                match handle_ipc_command(&rt, req.cmd.trim()).await {
                    Ok(data) => IpcResponse {
                        ok: true,
                        data: Some(data),
                        error: None,
                    },
                    Err(e) => IpcResponse {
                        ok: false,
                        data: None,
                        error: Some(e.to_string()),
                    },
                }
            }
        }
        Err(e) => IpcResponse {
            ok: false,
            data: None,
            error: Some(format!("invalid IPC request JSON: {e}")),
        },
    };

    if let Ok(mut out) = serde_json::to_string(&resp) {
        out.push('\n');
        let _ = tokio::time::timeout(IPC_IO_TIMEOUT, wr.write_all(out.as_bytes())).await;
        let _ = tokio::time::timeout(IPC_IO_TIMEOUT, wr.flush()).await;
    }
}

#[cfg(unix)]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 96;

#[cfg(unix)]
fn current_euid_unix() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: `geteuid` is always safe to call and has no invariants.
    unsafe { geteuid() }
}

/// Resolves a Unix domain socket path that always fits within `SUN_LEN` (104 bytes on macOS).
/// Uses `<data_dir>/hub.sock` directly when <= 96 bytes, otherwise falls back to a private
/// `0700` per-user directory `/tmp/rdhub-<euid>/<sha256(data_dir)[..16]>.sock`.
#[cfg(unix)]
fn resolve_unix_socket_path(paths: &HubPaths, create_fallback_dir: bool) -> HubResult<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let direct = paths.ipc_socket_path();
    if direct.as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_BYTES {
        return Ok(direct);
    }

    let canon_root = fs::canonicalize(paths.root()).unwrap_or_else(|_| paths.root().to_path_buf());
    let hash = crate::pki::sha256_hex(canon_root.as_os_str().as_bytes());
    let fallback_dir = PathBuf::from(format!("/tmp/rdhub-{}", current_euid_unix()));
    if create_fallback_dir {
        if fallback_dir.exists() {
            crate::paths::validate_private_path(&fallback_dir, true)?;
        } else {
            crate::paths::create_private_dir(&fallback_dir)?;
            crate::paths::validate_private_path(&fallback_dir, true)?;
        }
    } else if fallback_dir.exists() {
        crate::paths::validate_private_path(&fallback_dir, true)?;
    }
    Ok(fallback_dir.join(format!("{}.sock", &hash[..16])))
}

/// Starts the local control IPC server bound inside the Hub data directory:
/// - Unix: `0600` Unix domain socket (`hub.sock`, or `/tmp/rdhub-<uid>/<hash>.sock` if path > 96 bytes)
/// - Non-Unix (Windows): authenticated loopback TCP endpoint recorded in private `hub.ipc`
#[cfg(unix)]
pub fn start_ipc_server(rt: Arc<HubRuntime>) -> HubResult<RunningIpcServer> {
    let sock_path = resolve_unix_socket_path(&rt.paths, true)?;
    if sock_path.exists() {
        let _ = fs::remove_file(&sock_path);
    }
    let listener = tokio::net::UnixListener::bind(&sock_path)?;
    crate::paths::enforce_file_mode_0600(&sock_path)?;

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_ok() && *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        continue;
                    };
                    let rt_conn = Arc::clone(&rt);
                    tokio::spawn(async move {
                        serve_ipc_stream(stream, rt_conn, None).await;
                    });
                }
            }
        }
    });

    Ok(RunningIpcServer {
        endpoint_path: sock_path,
        shutdown_tx,
        join_handle: Some(handle),
    })
}

/// Queries the running daemon over the local Unix domain socket.
/// Returns `Ok(None)` when no daemon is listening on the socket.
#[cfg(unix)]
pub async fn query_ipc(paths: &HubPaths, cmd: &str) -> HubResult<Option<Value>> {
    let sock_path = resolve_unix_socket_path(paths, false)?;
    if !sock_path.exists() {
        return Ok(None);
    }
    let stream = match tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::UnixStream::connect(&sock_path),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(_)) | Err(_) => return Ok(None),
    };
    query_ipc_stream(stream, cmd, None).await.map(Some)
}

#[cfg(not(unix))]
#[derive(Debug, Serialize, Deserialize)]
struct LoopbackIpcInfo {
    port: u16,
    token: String,
}

#[cfg(not(unix))]
pub fn start_ipc_server(rt: Arc<HubRuntime>) -> HubResult<RunningIpcServer> {
    use rand::RngCore;
    let std_listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    std_listener.set_nonblocking(true)?;
    let port = std_listener.local_addr()?.port();
    let listener = tokio::net::TcpListener::from_std(std_listener)?;

    let mut raw_token = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw_token);
    let token = hex::encode(raw_token);

    let endpoint_path = rt.paths.ipc_endpoint_file();
    let info = LoopbackIpcInfo {
        port,
        token: token.clone(),
    };
    crate::paths::write_private_file(&endpoint_path, &serde_json::to_vec(&info)?)?;

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_ok() && *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        continue;
                    };
                    let rt_conn = Arc::clone(&rt);
                    let tok = token.clone();
                    tokio::spawn(async move {
                        serve_ipc_stream(stream, rt_conn, Some(tok)).await;
                    });
                }
            }
        }
    });

    Ok(RunningIpcServer {
        endpoint_path,
        shutdown_tx,
        join_handle: Some(handle),
    })
}

#[cfg(not(unix))]
pub async fn query_ipc(paths: &HubPaths, cmd: &str) -> HubResult<Option<Value>> {
    let endpoint_path = paths.ipc_endpoint_file();
    if !endpoint_path.exists() {
        return Ok(None);
    }
    let Ok(bytes) = fs::read(&endpoint_path) else {
        return Ok(None);
    };
    let Ok(info) = serde_json::from_slice::<LoopbackIpcInfo>(&bytes) else {
        return Ok(None);
    };
    let stream = match tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::TcpStream::connect(("127.0.0.1", info.port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(_)) | Err(_) => return Ok(None),
    };
    query_ipc_stream(stream, cmd, Some(info.token))
        .await
        .map(Some)
}

async fn query_ipc_stream<S>(mut stream: S, cmd: &str, token: Option<String>) -> HubResult<Value>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let req = IpcRequest {
        cmd: cmd.to_string(),
        token,
    };
    let mut line = serde_json::to_string(&req)?;
    line.push('\n');
    tokio::time::timeout(IPC_IO_TIMEOUT, stream.write_all(line.as_bytes()))
        .await
        .map_err(|_| HubError::Internal("IPC request write timed out".into()))??;
    tokio::time::timeout(IPC_IO_TIMEOUT, stream.flush())
        .await
        .map_err(|_| HubError::Internal("IPC request flush timed out".into()))??;

    let mut reader = BufReader::new(stream);
    let mut resp_line = String::new();
    tokio::time::timeout(IPC_IO_TIMEOUT, reader.read_line(&mut resp_line))
        .await
        .map_err(|_| HubError::Internal("IPC response read timed out".into()))??;
    let resp: IpcResponse = serde_json::from_str(resp_line.trim())?;
    if resp.ok {
        Ok(resp.data.unwrap_or_else(|| json!({})))
    } else {
        Err(HubError::Internal(
            resp.error.unwrap_or_else(|| "IPC command failed".into()),
        ))
    }
}
