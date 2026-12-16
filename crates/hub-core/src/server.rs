use crate::error::{HubError, HubResult};
use crate::network::is_allowed_peer_ip;
use crate::pairing::PairFinishOutcome;
use crate::pki::sha256_hex;
use crate::runtime::HubRuntime;
use crate::storage::DeviceRecord;
use crate::ws_session::handle_ws_connection;
use axum::body::Body;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State, WebSocketUpgrade};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use hub_proto::{
    DeviceAuthErrorCode, ErrorBody, ErrorCode, MAX_IMAGE_UPLOAD_BYTES, MAX_TEXT_FRAME_BYTES,
    PairFinishRequest, PairRequest, PairRevealRequest, PairStartRequest,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::de::DeserializeOwned;
use serde_json::json;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

const MAX_HEADER_BYTES: usize = 16 * 1024;
const HTTP1_MAX_BUF_SIZE: usize = 32 * 1024;
const MAX_UNAUTH_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct ConnMeta {
    pub peer_addr: SocketAddr,
    pub peer_cert_der: Option<Vec<u8>>,
    pub peer_fingerprint: Option<String>,
}

#[derive(Debug, Clone)]
struct AuthenticatedDevice {
    device: DeviceRecord,
    matched_next: bool,
    peer_fingerprint: String,
}

enum BodyReadError {
    TooLarge,
    Timeout,
    Revoked,
    InvalidBody,
}

async fn wait_for_revoked(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

async fn read_body_bounded(
    body: Body,
    max_bytes: usize,
    timeout: Duration,
    mut revoke_rx: Option<watch::Receiver<bool>>,
) -> Result<Vec<u8>, BodyReadError> {
    if let Some(ref rx) = revoke_rx
        && *rx.borrow()
    {
        return Err(BodyReadError::Revoked);
    }

    let read_fut = async {
        let mut stream = body.into_data_stream();
        let mut buf = Vec::new();
        loop {
            let next_chunk = if let Some(ref mut rx) = revoke_rx {
                tokio::select! {
                    biased;
                    _ = wait_for_revoked(rx) => return Err(BodyReadError::Revoked),
                    chunk = stream.next() => chunk,
                }
            } else {
                stream.next().await
            };
            match next_chunk {
                Some(Ok(bytes)) => {
                    if buf.len().saturating_add(bytes.len()) > max_bytes {
                        return Err(BodyReadError::TooLarge);
                    }
                    buf.extend_from_slice(&bytes);
                }
                Some(Err(_)) => return Err(BodyReadError::InvalidBody),
                None => return Ok(buf),
            }
        }
    };

    match tokio::time::timeout(timeout, read_fut).await {
        Ok(res) => res,
        Err(_) => Err(BodyReadError::Timeout),
    }
}

async fn read_json_body_bounded<T: DeserializeOwned>(
    body: Body,
    max_bytes: usize,
    timeout: Duration,
) -> Result<T, Box<Response>> {
    let bytes = match read_body_bounded(body, max_bytes, timeout, None).await {
        Ok(b) => b,
        Err(BodyReadError::TooLarge) => {
            return Err(Box::new(
                (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    Json(json!({ "error": "FILE_TOO_LARGE", "msg": "request body exceeds limit" })),
                )
                    .into_response(),
            ));
        }
        Err(BodyReadError::Timeout) => {
            return Err(Box::new(
                (
                    StatusCode::REQUEST_TIMEOUT,
                    Json(json!({ "error": "PAIR_EXPIRED", "msg": "request body read timed out" })),
                )
                    .into_response(),
            ));
        }
        Err(BodyReadError::Revoked) => {
            return Err(Box::new(device_auth_401(
                DeviceAuthErrorCode::DeviceRevoked,
            )));
        }
        Err(BodyReadError::InvalidBody) => {
            return Err(Box::new(
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": "BAD_REQUEST", "msg": "failed to read request body" })),
                )
                    .into_response(),
            ));
        }
    };

    serde_json::from_slice::<T>(&bytes).map_err(|e| {
        Box::new(
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "BAD_REQUEST", "msg": format!("invalid JSON body: {e}") })),
            )
                .into_response(),
        )
    })
}

pub struct RunningServer {
    pub local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    join_handles: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningServer {
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        for handle in self.join_handles {
            let _ = handle.await;
        }
    }
}

/// Starts the TLS 1.3 Axum server on the requested address(es).
/// When `bind_addr` is `0.0.0.0:<port>`, also attempts to bind `[::]:<port>` if dual-stack isn't already bound.
pub async fn start_server(rt: Arc<HubRuntime>, bind_addr: SocketAddr) -> HubResult<RunningServer> {
    let tls_cfg = rt.pki.build_tls_server_config()?;
    let acceptor = TlsAcceptor::from(tls_cfg);

    let primary_listener = TcpListener::bind(bind_addr).await?;
    let local_addr = primary_listener.local_addr()?;
    rt.set_bound_port(local_addr.port());

    let mut listeners = vec![primary_listener];
    if bind_addr.ip() == IpAddr::V4(Ipv4Addr::UNSPECIFIED) {
        let v6_addr = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), local_addr.port());
        if let Ok(v6_listener) = bind_ipv6_only_listener(v6_addr) {
            listeners.push(v6_listener);
        }
    }

    let router = build_router(Arc::clone(&rt));
    let conn_sem = Arc::new(Semaphore::new(rt.tuning.max_concurrent_connections.max(1)));
    let unauth_sem = Arc::new(Semaphore::new(rt.tuning.max_unauth_connections.max(1)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut join_handles = Vec::new();

    for listener in listeners {
        let rt_clone = Arc::clone(&rt);
        let acceptor_clone = acceptor.clone();
        let router_clone = router.clone();
        let sem_clone = Arc::clone(&conn_sem);
        let unauth_sem_clone = Arc::clone(&unauth_sem);
        let mut rx = shutdown_rx.clone();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = rx.changed() => {
                        if changed.is_ok() && *rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, peer_addr)) = accepted else {
                            continue;
                        };
                        if !is_allowed_peer_ip(peer_addr.ip()) {
                            rt_clone.rejected_connections.fetch_add(1, Ordering::Relaxed);
                            drop(stream);
                            continue;
                        }
                        if rt_clone.config.read().unwrap().paused {
                            drop(stream);
                            continue;
                        }
                        let Ok(permit) = Arc::clone(&sem_clone).try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };

                        let rt_conn = Arc::clone(&rt_clone);
                        let acceptor_conn = acceptor_clone.clone();
                        let router_conn = router_clone.clone();
                        let unauth_sem_conn = Arc::clone(&unauth_sem_clone);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let tls_timeout = rt_conn.tuning.http_header_read_timeout;
                            let tls_stream = match tokio::time::timeout(
                                tls_timeout,
                                acceptor_conn.accept(stream),
                            ).await {
                                Ok(Ok(s)) => s,
                                Ok(Err(e)) => {
                                    // 配对时的证书指纹探测会在握手后主动断开，属于正常情况，所以只记 debug。
                                    tracing::debug!(peer = %peer_addr, error = %e, "tls handshake failed");
                                    return;
                                }
                                Err(_) => {
                                    tracing::debug!(peer = %peer_addr, "tls handshake timed out");
                                    return;
                                }
                            };

                            let peer_cert_der = tls_stream
                                .get_ref()
                                .1
                                .peer_certificates()
                                .and_then(|certs| certs.first())
                                .map(|c| c.as_ref().to_vec());
                            let peer_fingerprint = peer_cert_der.as_deref().map(sha256_hex);

                            // Unauthenticated connections are strictly capped inside a smaller
                            // dedicated concurrency quota so unauthenticated LAN hosts cannot
                            // starve paired mTLS devices.
                            let is_authenticated = rt_conn
                                .authenticate_client_cert(peer_cert_der.as_deref())
                                .is_ok();
                            let _unauth_permit = if is_authenticated {
                                None
                            } else {
                                match unauth_sem_conn.try_acquire_owned() {
                                    Ok(p) => Some(p),
                                    Err(_) => return,
                                }
                            };

                            let meta = ConnMeta {
                                peer_addr,
                                peer_cert_der,
                                peer_fingerprint,
                            };
                            let io = TokioIo::new(tls_stream);
                            let svc = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                                let router_req = router_conn.clone();
                                let meta_req = meta.clone();
                                async move {
                                    req.extensions_mut().insert(meta_req);
                                    let axum_req = req.map(Body::new);
                                    router_req.oneshot(axum_req).await
                                }
                            });

                            let _ = http1::Builder::new()
                                .timer(TokioTimer::new())
                                .header_read_timeout(rt_conn.tuning.http_header_read_timeout)
                                .max_buf_size(HTTP1_MAX_BUF_SIZE)
                                .keep_alive(is_authenticated)
                                .serve_connection(io, svc)
                                .with_upgrades()
                                .await;
                        });
                    }
                }
            }
        });
        join_handles.push(handle);
    }

    Ok(RunningServer {
        local_addr,
        shutdown_tx,
        join_handles,
    })
}

fn bind_ipv6_only_listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    let sock = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    sock.set_only_v6(true)?;
    sock.set_reuse_address(true)?;
    sock.bind(&addr.into())?;
    sock.listen(128)?;
    sock.set_nonblocking(true)?;
    let std_listener: std::net::TcpListener = sock.into();
    TcpListener::from_std(std_listener)
}

fn build_router(rt: Arc<HubRuntime>) -> Router {
    let pair_routes = Router::new()
        .route("/v2/ca", get(route_ca))
        .route("/v2/pair", post(route_pair_qr))
        .route("/v2/pair/start", post(route_pair_start))
        .route("/v2/pair/reveal", post(route_pair_reveal))
        .route("/v2/pair/finish", post(route_pair_finish))
        .layer(DefaultBodyLimit::max(MAX_UNAUTH_BODY_BYTES));

    let authed_routes = Router::new()
        .route("/v2/blob/{id}", get(route_blob_get).put(route_blob_put))
        .route("/v2/ws", get(route_ws))
        .route("/v2/skydive", post(route_skydive))
        .layer(DefaultBodyLimit::max(MAX_IMAGE_UPLOAD_BYTES))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&rt),
            require_client_cert_auth,
        ));

    Router::new()
        .merge(pair_routes)
        .merge(authed_routes)
        .layer(middleware::from_fn(reject_browser_headers_and_oversized))
        .with_state(rt)
}

/// Rejects ANY request carrying `Origin` or `Sec-Fetch-Site` (HTTP 403), and enforces header limit <= 16 KiB.
async fn reject_browser_headers_and_oversized(req: Request, next: Next) -> Response {
    let headers = req.headers();
    if headers.contains_key(header::ORIGIN) || headers.contains_key("sec-fetch-site") {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "FORBIDDEN", "msg": "browser-origin requests are forbidden" })),
        )
            .into_response();
    }

    let mut header_bytes = 0usize;
    for (k, v) in headers.iter() {
        header_bytes += k.as_str().len() + v.as_bytes().len() + 4;
        if header_bytes > MAX_HEADER_BYTES {
            return (
                StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
                Json(json!({ "error": "BAD_REQUEST", "msg": "request headers exceed 16 KiB" })),
            )
                .into_response();
        }
    }

    next.run(req).await
}

/// Authenticates the TLS client certificate BEFORE reading request bodies or upgrading WebSockets.
async fn require_client_cert_auth(
    State(rt): State<Arc<HubRuntime>>,
    mut req: Request,
    next: Next,
) -> Response {
    let Some(meta) = req.extensions().get::<ConnMeta>().cloned() else {
        return device_auth_401(DeviceAuthErrorCode::DeviceUnknown);
    };
    let (device, matched_next) = match rt.authenticate_client_cert(meta.peer_cert_der.as_deref()) {
        Ok(pair) => pair,
        Err(code) => {
            tracing::info!(peer = %meta.peer_addr, code = ?code, path = %req.uri().path(), "client certificate rejected");
            return device_auth_401(code);
        }
    };
    let Some(peer_fingerprint) = meta.peer_fingerprint else {
        return device_auth_401(DeviceAuthErrorCode::DeviceUnknown);
    };
    req.extensions_mut().insert(AuthenticatedDevice {
        device,
        matched_next,
        peer_fingerprint,
    });
    next.run(req).await
}

async fn route_ca() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn route_pair_qr(
    State(rt): State<Arc<HubRuntime>>,
    Extension(meta): Extension<ConnMeta>,
    body: Body,
) -> Response {
    let timeout = rt.tuning.http_unauth_body_timeout;
    let fut = async move {
        let req: PairRequest =
            match read_json_body_bounded(body, MAX_UNAUTH_BODY_BYTES, timeout).await {
                Ok(r) => r,
                Err(resp) => return Ok::<Response, HubError>(*resp),
            };
        rt.pairing.check_rate_limit(meta.peer_addr.ip())?;
        let resp = rt.pairing.redeem_qr_pair(
            &rt.db,
            &rt.pki,
            &rt.host_name(),
            rt.advertised_addresses(),
            req,
        )?;
        rt.notify_ui_changed();
        Ok::<_, HubError>((StatusCode::OK, Json(resp)).into_response())
    };
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            Json(json!({ "error": "PAIR_EXPIRED" })),
        )
            .into_response(),
    }
}

async fn route_pair_start(
    State(rt): State<Arc<HubRuntime>>,
    Extension(meta): Extension<ConnMeta>,
    body: Body,
) -> Response {
    let timeout = rt.tuning.http_unauth_body_timeout;
    let fut = async move {
        let req: PairStartRequest =
            match read_json_body_bounded(body, MAX_UNAUTH_BODY_BYTES, timeout).await {
                Ok(r) => r,
                Err(resp) => return Ok::<Response, HubError>(*resp),
            };
        rt.pairing.check_rate_limit(meta.peer_addr.ip())?;
        let discovery_enabled = rt.config.read().unwrap().discovery_pairing;
        let resp = rt
            .pairing
            .start_discovery_pair(&rt.db, &rt.pki, discovery_enabled, req)?;
        rt.notify_ui_changed();
        Ok::<_, HubError>((StatusCode::OK, Json(resp)).into_response())
    };
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            Json(json!({ "error": "PAIR_EXPIRED" })),
        )
            .into_response(),
    }
}

async fn route_pair_reveal(State(rt): State<Arc<HubRuntime>>, body: Body) -> Response {
    let timeout = rt.tuning.http_unauth_body_timeout;
    let fut = async move {
        let req: PairRevealRequest =
            match read_json_body_bounded(body, MAX_UNAUTH_BODY_BYTES, timeout).await {
                Ok(r) => r,
                Err(resp) => return Ok::<Response, HubError>(*resp),
            };
        let resp = rt.pairing.reveal_discovery_pair(&rt.pki, req)?;
        rt.notify_ui_changed();
        Ok::<_, HubError>((StatusCode::OK, Json(resp)).into_response())
    };
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            Json(json!({ "error": "PAIR_EXPIRED" })),
        )
            .into_response(),
    }
}

async fn route_pair_finish(State(rt): State<Arc<HubRuntime>>, body: Body) -> Response {
    let body_timeout = rt.tuning.http_unauth_body_timeout;
    let req: PairFinishRequest =
        match read_json_body_bounded(body, MAX_UNAUTH_BODY_BYTES, body_timeout).await {
            Ok(r) => r,
            Err(resp) => return *resp,
        };
    let poll_timeout = rt.tuning.pair_finish_poll_timeout;
    let http_timeout = rt.tuning.http_pair_finish_timeout;
    let host_name = rt.host_name();
    let fut = rt.pairing.finish_discovery_pair(
        &rt.db,
        &rt.pki,
        &host_name,
        rt.advertised_addresses(),
        req,
        poll_timeout,
    );
    match tokio::time::timeout(http_timeout, fut).await {
        Ok(Ok(PairFinishOutcome::Completed(resp))) => {
            rt.notify_ui_changed();
            (StatusCode::OK, Json(resp)).into_response()
        }
        Ok(Ok(PairFinishOutcome::Pending(pending))) => {
            (StatusCode::ACCEPTED, Json(pending)).into_response()
        }
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (StatusCode::ACCEPTED, Json(json!({ "pending": true }))).into_response(),
    }
}

async fn route_ws(
    State(rt): State<Arc<HubRuntime>>,
    Extension(auth): Extension<AuthenticatedDevice>,
    Extension(meta): Extension<ConnMeta>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let ws = match ws {
        Ok(up) => up,
        Err(rej) => {
            tracing::info!(peer = %meta.peer_addr, device = %auth.device.id, rejection = %rej, "websocket upgrade rejected");
            return rej.into_response();
        }
    };
    tracing::info!(peer = %meta.peer_addr, device = %auth.device.id, name = %auth.device.name, "websocket connected");

    ws.max_message_size(MAX_TEXT_FRAME_BYTES)
        .max_frame_size(MAX_TEXT_FRAME_BYTES)
        .on_upgrade(move |socket| {
            handle_ws_connection(
                rt,
                auth.device,
                auth.peer_fingerprint,
                auth.matched_next,
                socket,
            )
        })
}

async fn route_skydive(
    State(rt): State<Arc<HubRuntime>>,
    Extension(auth): Extension<AuthenticatedDevice>,
    body: Body,
) -> Response {
    use crate::skydive::{Lease, failure};
    let mut response = async {
        let revoke = rt.subscribe_device_revocation(&auth.device.id);
        let lease = match Lease::acquire(&rt, auth.device.id, auth.peer_fingerprint) {
            Ok(lease) => lease,
            Err(code) => return failure(code),
        };
        let bytes =
            match read_body_bounded(body, 32 * 1024, Duration::from_secs(3), Some(revoke)).await {
                Ok(bytes) => bytes,
                Err(BodyReadError::Revoked) => return failure("FORBIDDEN"),
                Err(_) => return failure("BAD_REQUEST"),
            };
        crate::skydive::dispatch(rt, lease, bytes).await
    }
    .await
    .into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn route_blob_get(
    State(rt): State<Arc<HubRuntime>>,
    Extension(_auth): Extension<AuthenticatedDevice>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match rt.blobs.get_blob(&rt.db, &id) {
        Ok((mime, bytes)) => {
            let mut resp = (StatusCode::OK, bytes).into_response();
            let headers = resp.headers_mut();
            if let Ok(hv) = HeaderValue::from_str(&mime) {
                headers.insert(header::CONTENT_TYPE, hv);
            }
            headers.insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            resp
        }
        Err(err) => hub_error_http_response(err),
    }
}

async fn route_blob_put(
    State(rt): State<Arc<HubRuntime>>,
    Extension(auth): Extension<AuthenticatedDevice>,
    AxumPath(upload_id): AxumPath<String>,
    body: Body,
) -> Response {
    let revoke_rx = rt.subscribe_device_revocation(&auth.device.id);
    let dev_before =
        match rt.verify_device_fingerprint_active(&auth.device.id, &auth.peer_fingerprint) {
            Ok((dev, _)) => dev,
            Err(code) => return device_auth_401(code),
        };
    if dev_before.role == hub_proto::DeviceRole::Viewer
        || rt.effective_cap_for(dev_before.cap) == hub_proto::NormMode::ReadOnly
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "FORBIDDEN", "msg": "upload forbidden for viewer or read_only cap" })),
        )
            .into_response();
    }

    let bytes = match read_body_bounded(
        body,
        MAX_IMAGE_UPLOAD_BYTES,
        rt.tuning.http_blob_upload_timeout,
        Some(revoke_rx),
    )
    .await
    {
        Ok(b) => b,
        Err(BodyReadError::Revoked) => return device_auth_401(DeviceAuthErrorCode::DeviceRevoked),
        Err(BodyReadError::TooLarge) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                Json(json!({ "error": "FILE_TOO_LARGE", "msg": "blob exceeds 10 MiB limit" })),
            )
                .into_response();
        }
        Err(BodyReadError::Timeout) => {
            return (
                StatusCode::REQUEST_TIMEOUT,
                Json(json!({ "error": "BAD_REQUEST", "msg": "blob upload timed out" })),
            )
                .into_response();
        }
        Err(BodyReadError::InvalidBody) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "BAD_REQUEST", "msg": "failed to read blob upload body" })),
            )
                .into_response();
        }
    };

    // Re-verify active, non-revoked, and still writable before committing the blob (P2-01).
    let dev_after =
        match rt.verify_device_fingerprint_active(&auth.device.id, &auth.peer_fingerprint) {
            Ok((dev, _)) => dev,
            Err(code) => return device_auth_401(code),
        };
    if dev_after.role == hub_proto::DeviceRole::Viewer
        || rt.effective_cap_for(dev_after.cap) == hub_proto::NormMode::ReadOnly
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "FORBIDDEN", "msg": "upload forbidden for viewer or read_only cap" })),
        )
            .into_response();
    }

    match rt
        .blobs
        .complete_upload(&rt.db, &auth.device.id, &upload_id, &bytes)
    {
        Ok(blob) => (StatusCode::OK, Json(json!({ "blob": blob }))).into_response(),
        Err(err) => hub_error_http_response(err),
    }
}

fn device_auth_401(code: DeviceAuthErrorCode) -> Response {
    let mut resp = (StatusCode::UNAUTHORIZED, Json(json!({ "error": code }))).into_response();
    resp.headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    resp
}

fn hub_error_http_response(err: HubError) -> Response {
    let body: ErrorBody = err.into_error_body();
    let status = match body.code {
        ErrorCode::BadRequest | ErrorCode::PairCommitMismatch | ErrorCode::BlobRejected => {
            StatusCode::BAD_REQUEST
        }
        ErrorCode::Forbidden | ErrorCode::PairDenied | ErrorCode::PairDisabled => {
            StatusCode::FORBIDDEN
        }
        ErrorCode::NotFound => StatusCode::NOT_FOUND,
        ErrorCode::PairBusy | ErrorCode::PairLimit => StatusCode::CONFLICT,
        ErrorCode::PairExpired | ErrorCode::Expired => StatusCode::GONE,
        ErrorCode::PairCodeInvalid => StatusCode::UNAUTHORIZED,
        ErrorCode::TooManyRequests => StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::FileTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(json!({ "error": body.code, "msg": body.msg, "data": body.data })),
    )
        .into_response()
}
