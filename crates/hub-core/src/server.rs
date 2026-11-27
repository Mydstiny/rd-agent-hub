use crate::error::{HubError, HubResult};
use crate::network::is_allowed_peer_ip;
use crate::pairing::PairFinishOutcome;
use crate::runtime::HubRuntime;
use crate::ws_session::handle_ws_connection;
use axum::body::Bytes;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State, WebSocketUpgrade};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use hub_proto::{
    DeviceAuthErrorCode, ErrorBody, ErrorCode, MAX_IMAGE_UPLOAD_BYTES, MAX_TEXT_FRAME_BYTES,
    PairFinishRequest, PairRequest, PairRevealRequest, PairStartRequest,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

const MAX_CONCURRENT_CONNECTIONS: usize = 64;
const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_UNAUTH_BODY_BYTES: usize = 64 * 1024;
const UNAUTH_TIMEOUT: Duration = Duration::from_secs(10);
const PAIR_FINISH_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct ConnMeta {
    pub peer_addr: SocketAddr,
    pub peer_cert_der: Option<Vec<u8>>,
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
        if let Ok(v6_listener) = TcpListener::bind(v6_addr).await {
            listeners.push(v6_listener);
        }
    }

    let router = build_router(Arc::clone(&rt));
    let conn_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut join_handles = Vec::new();

    for listener in listeners {
        let rt_clone = Arc::clone(&rt);
        let acceptor_clone = acceptor.clone();
        let router_clone = router.clone();
        let sem_clone = Arc::clone(&conn_sem);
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

                        let acceptor_conn = acceptor_clone.clone();
                        let router_conn = router_clone.clone();
                        tokio::spawn(async move {
                            let _permit = permit;
                            let tls_stream = match tokio::time::timeout(
                                Duration::from_secs(10),
                                acceptor_conn.accept(stream),
                            ).await {
                                Ok(Ok(s)) => s,
                                _ => return,
                            };

                            let peer_cert_der = tls_stream
                                .get_ref()
                                .1
                                .peer_certificates()
                                .and_then(|certs| certs.first())
                                .map(|c| c.as_ref().to_vec());

                            let meta = ConnMeta {
                                peer_addr,
                                peer_cert_der,
                            };
                            let io = TokioIo::new(tls_stream);
                            let svc = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                                let router_req = router_conn.clone();
                                let meta_req = meta.clone();
                                async move {
                                    req.extensions_mut().insert(meta_req);
                                    let axum_req = req.map(axum::body::Body::new);
                                    router_req.oneshot(axum_req).await
                                }
                            });

                            let _ = http1::Builder::new()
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

fn build_router(rt: Arc<HubRuntime>) -> Router {
    let pair_routes = Router::new()
        .route("/v2/ca", get(route_ca))
        .route("/v2/pair", post(route_pair_qr))
        .route("/v2/pair/start", post(route_pair_start))
        .route("/v2/pair/reveal", post(route_pair_reveal))
        .route("/v2/pair/finish", post(route_pair_finish))
        .layer(DefaultBodyLimit::max(MAX_UNAUTH_BODY_BYTES));

    let blob_routes = Router::new()
        .route("/v2/blob/{id}", get(route_blob_get).put(route_blob_put))
        .layer(DefaultBodyLimit::max(MAX_IMAGE_UPLOAD_BYTES));

    Router::new()
        .merge(pair_routes)
        .merge(blob_routes)
        .route("/v2/ws", get(route_ws))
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

async fn route_ca() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn route_pair_qr(
    State(rt): State<Arc<HubRuntime>>,
    Extension(meta): Extension<ConnMeta>,
    Json(req): Json<PairRequest>,
) -> Response {
    let fut = async move {
        rt.pairing.check_rate_limit(meta.peer_addr.ip())?;
        let resp = rt.pairing.redeem_qr_pair(
            &rt.db,
            &rt.pki,
            &rt.host_name(),
            rt.advertised_addresses(),
            req,
        )?;
        Ok::<_, HubError>((StatusCode::OK, Json(resp)).into_response())
    };
    match tokio::time::timeout(UNAUTH_TIMEOUT, fut).await {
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
    Json(req): Json<PairStartRequest>,
) -> Response {
    let fut = async move {
        rt.pairing.check_rate_limit(meta.peer_addr.ip())?;
        let discovery_enabled = rt.config.read().unwrap().discovery_pairing;
        let resp = rt
            .pairing
            .start_discovery_pair(&rt.db, &rt.pki, discovery_enabled, req)?;
        Ok::<_, HubError>((StatusCode::OK, Json(resp)).into_response())
    };
    match tokio::time::timeout(UNAUTH_TIMEOUT, fut).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            Json(json!({ "error": "PAIR_EXPIRED" })),
        )
            .into_response(),
    }
}

async fn route_pair_reveal(
    State(rt): State<Arc<HubRuntime>>,
    Json(req): Json<PairRevealRequest>,
) -> Response {
    let fut = async move {
        let resp = rt.pairing.reveal_discovery_pair(&rt.pki, req)?;
        Ok::<_, HubError>((StatusCode::OK, Json(resp)).into_response())
    };
    match tokio::time::timeout(UNAUTH_TIMEOUT, fut).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (
            StatusCode::REQUEST_TIMEOUT,
            Json(json!({ "error": "PAIR_EXPIRED" })),
        )
            .into_response(),
    }
}

async fn route_pair_finish(
    State(rt): State<Arc<HubRuntime>>,
    Json(req): Json<PairFinishRequest>,
) -> Response {
    let poll_timeout = rt.tuning.pair_finish_poll_timeout;
    let host_name = rt.host_name();
    let fut = rt.pairing.finish_discovery_pair(
        &rt.db,
        &rt.pki,
        &host_name,
        rt.advertised_addresses(),
        req,
        poll_timeout,
    );
    match tokio::time::timeout(PAIR_FINISH_HTTP_TIMEOUT, fut).await {
        Ok(Ok(PairFinishOutcome::Completed(resp))) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Ok(PairFinishOutcome::Pending(pending))) => {
            (StatusCode::ACCEPTED, Json(pending)).into_response()
        }
        Ok(Err(err)) => hub_error_http_response(err),
        Err(_) => (StatusCode::ACCEPTED, Json(json!({ "pending": true }))).into_response(),
    }
}

async fn route_ws(
    State(rt): State<Arc<HubRuntime>>,
    Extension(meta): Extension<ConnMeta>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    // Authenticate mTLS client cert BEFORE WebSocket upgrade so missing/revoked/expired certs
    // always receive HTTP 401 JSON (03-hub.md section 6).
    let (device, matched_next) = match rt.authenticate_client_cert(meta.peer_cert_der.as_deref()) {
        Ok(pair) => pair,
        Err(code) => return device_auth_401(code),
    };

    let ws = match ws {
        Ok(up) => up,
        Err(rej) => return rej.into_response(),
    };

    ws.max_message_size(MAX_TEXT_FRAME_BYTES)
        .max_frame_size(MAX_TEXT_FRAME_BYTES)
        .on_upgrade(move |socket| handle_ws_connection(rt, device, matched_next, socket))
}

async fn route_blob_get(
    State(rt): State<Arc<HubRuntime>>,
    Extension(meta): Extension<ConnMeta>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if let Err(code) = rt.authenticate_client_cert(meta.peer_cert_der.as_deref()) {
        return device_auth_401(code);
    }
    match rt.blobs.get_blob(&rt.db, &id) {
        Ok((mime, bytes)) => {
            let mut resp = (StatusCode::OK, bytes).into_response();
            if let Ok(hv) = HeaderValue::from_str(&mime) {
                resp.headers_mut().insert(header::CONTENT_TYPE, hv);
            }
            resp
        }
        Err(err) => hub_error_http_response(err),
    }
}

async fn route_blob_put(
    State(rt): State<Arc<HubRuntime>>,
    Extension(meta): Extension<ConnMeta>,
    AxumPath(upload_id): AxumPath<String>,
    body: Bytes,
) -> Response {
    let (device, _) = match rt.authenticate_client_cert(meta.peer_cert_der.as_deref()) {
        Ok(pair) => pair,
        Err(code) => return device_auth_401(code),
    };
    match rt
        .blobs
        .complete_upload(&rt.db, &device.id, &upload_id, &body)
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
