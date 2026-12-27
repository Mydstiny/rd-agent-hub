use crate::runtime::{HubRuntime, OutboundMsg, OutboundQueue, RequestContext, make_conn_id};
use crate::storage::DeviceRecord;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use hub_proto::{
    ClientFrame, ConnectionScope, ErrorBody, ErrorCode, HubHelloParams, MAX_INFLIGHT_REQUESTS,
    MAX_TEXT_FRAME_BYTES, MethodName, ResponseTag, ServerFrame, WS_CLOSE_REVOKED,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Semaphore, watch};

const WRITER_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

async fn wait_for_cancel(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
    // Sender dropped; treat as cancelled so the loop terminates cleanly.
}

pub async fn handle_ws_connection(
    rt: Arc<HubRuntime>,
    mut device: DeviceRecord,
    peer_fingerprint: String,
    matched_next_cert: bool,
    socket: WebSocket,
) {
    let conn_id = make_conn_id();
    let outbound = Arc::new(OutboundQueue::new(rt.tuning.outbound_queue_cap));
    let (mut ws_tx, mut ws_rx) = socket.split();

    let mut revoke_rx = rt.subscribe_device_revocation(&device.id);
    let (conn_cancel_tx, mut conn_cancel_rx) = watch::channel(false);

    let writer_outbound = Arc::clone(&outbound);
    let ping_interval = rt.tuning.ws_ping_interval;
    let mut writer_task = tokio::spawn(async move {
        let mut ping_ticker = tokio::time::interval(ping_interval);
        ping_ticker.tick().await; // skip immediate tick
        loop {
            tokio::select! {
                maybe_msg = writer_outbound.pop() => {
                    match maybe_msg {
                        Some(OutboundMsg::Frame { text, .. }) => {
                            if ws_tx.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        Some(OutboundMsg::Close { code, reason }) => {
                            let _ = ws_tx.send(Message::Close(Some(CloseFrame {
                                code,
                                reason: reason.into(),
                            }))).await;
                            let _ = ws_tx.close().await;
                            break;
                        }
                        None => break,
                    }
                }
                _ = ping_ticker.tick() => {
                    if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    // Fast-fail if device was revoked between HTTP auth and WS task spawn
    if *revoke_rx.borrow()
        || rt
            .verify_device_fingerprint_active(&device.id, &peer_fingerprint)
            .is_err()
    {
        drop(ws_rx);
        outbound.push_close(WS_CLOSE_REVOKED, "device revoked or expired");
        let _ = tokio::time::timeout(WRITER_DRAIN_TIMEOUT, &mut writer_task).await;
        writer_task.abort();
        return;
    }

    // Phase 1: Require `hub.hello` within hello timeout (5s default)
    let hello_deadline = tokio::time::Instant::now() + rt.tuning.ws_hello_timeout;
    let mut active_scope: Option<ConnectionScope> = None;
    let mut active_locale = String::from("en-US");

    loop {
        let remaining = hello_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            outbound.push_close(1008, "hub.hello timeout");
            break;
        }
        let next = tokio::select! {
            biased;
            _ = wait_for_cancel(&mut revoke_rx) => {
                outbound.push_close(WS_CLOSE_REVOKED, "device revoked");
                break;
            }
            _ = wait_for_cancel(&mut conn_cancel_rx) => {
                break;
            }
            res = tokio::time::timeout(remaining, ws_rx.next()) => {
                match res {
                    Ok(Some(Ok(msg))) => msg,
                    Ok(Some(Err(_))) | Ok(None) => {
                        outbound.push_close(1000, "closed");
                        break;
                    }
                    Err(_) => {
                        outbound.push_close(1008, "hub.hello timeout");
                        break;
                    }
                }
            }
        };

        match next {
            Message::Text(text) => {
                if text.len() > MAX_TEXT_FRAME_BYTES {
                    outbound.push_close(1009, "frame exceeds 4 MiB");
                    break;
                }
                let frame: ClientFrame = match serde_json::from_str(text.as_str()) {
                    Ok(f) => f,
                    Err(e) => {
                        send_error_frame(
                            &outbound,
                            "",
                            ErrorBody {
                                code: ErrorCode::BadRequest,
                                msg: format!("invalid frame JSON: {e}"),
                                data: None,
                            },
                        );
                        continue;
                    }
                };
                if frame.m != MethodName::HubHello {
                    send_error_frame(
                        &outbound,
                        &frame.id,
                        ErrorBody {
                            code: ErrorCode::HelloRequired,
                            msg: "must complete hub.hello before calling other methods".to_string(),
                            data: None,
                        },
                    );
                    continue;
                }
                let hello_params: HubHelloParams = match serde_json::from_value(frame.p) {
                    Ok(p) => p,
                    Err(e) => {
                        send_error_frame(
                            &outbound,
                            &frame.id,
                            ErrorBody {
                                code: ErrorCode::BadRequest,
                                msg: format!("invalid hub.hello params: {e}"),
                                data: None,
                            },
                        );
                        continue;
                    }
                };
                match rt
                    .handle_hub_hello(
                        &conn_id,
                        &frame.id,
                        &mut device,
                        &peer_fingerprint,
                        matched_next_cert,
                        Arc::clone(&outbound),
                        conn_cancel_tx.clone(),
                        hello_params,
                    )
                    .await
                {
                    Ok((scope, locale)) => {
                        active_scope = Some(scope);
                        active_locale = locale;
                        break;
                    }
                    Err(e) => {
                        let body = e.into_error_body();
                        let fatal_auth = body.code == ErrorCode::Forbidden;
                        send_error_frame(&outbound, &frame.id, body);
                        if fatal_auth {
                            outbound.push_close(WS_CLOSE_REVOKED, "device auth rejected");
                            break;
                        }
                        continue;
                    }
                }
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Binary(_) => {
                outbound.push_close(1003, "binary frames are not supported on /v2/ws");
                break;
            }
            Message::Close(_) => {
                outbound.push_close(1000, "client closed");
                break;
            }
        }
    }

    // Phase 2: Main RPC loop with 60s idle timeout, 32 in-flight concurrency cap,
    // and immediate cancellation on device revocation or connection replacement.
    if let Some(scope) = active_scope {
        let inflight = Arc::new(Semaphore::new(MAX_INFLIGHT_REQUESTS));
        let idle_timeout = rt.tuning.ws_idle_timeout;

        loop {
            let next = tokio::select! {
                biased;
                _ = wait_for_cancel(&mut revoke_rx) => {
                    outbound.push_close(WS_CLOSE_REVOKED, "device revoked");
                    break;
                }
                _ = wait_for_cancel(&mut conn_cancel_rx) => {
                    break;
                }
                res = tokio::time::timeout(idle_timeout, ws_rx.next()) => {
                    match res {
                        Ok(Some(Ok(msg))) => msg,
                        Ok(Some(Err(_))) | Ok(None) => break,
                        Err(_) => {
                            outbound.push_close(1001, "idle timeout");
                            break;
                        }
                    }
                }
            };

            match next {
                Message::Text(text) => {
                    if text.len() > MAX_TEXT_FRAME_BYTES {
                        outbound.push_close(1009, "frame exceeds 4 MiB");
                        break;
                    }
                    let frame: ClientFrame = match serde_json::from_str(text.as_str()) {
                        Ok(f) => f,
                        Err(e) => {
                            send_error_frame(
                                &outbound,
                                "",
                                ErrorBody {
                                    code: ErrorCode::BadRequest,
                                    msg: format!("invalid frame JSON: {e}"),
                                    data: None,
                                },
                            );
                            continue;
                        }
                    };

                    let Ok(permit) = Arc::clone(&inflight).try_acquire_owned() else {
                        send_error_frame(
                            &outbound,
                            &frame.id,
                            ErrorBody {
                                code: ErrorCode::TooManyRequests,
                                msg: "in-flight RPC limit (32) exceeded".to_string(),
                                data: None,
                            },
                        );
                        continue;
                    };

                    let rt_clone = Arc::clone(&rt);
                    let outbound_clone = Arc::clone(&outbound);
                    let ctx = RequestContext {
                        conn_id: conn_id.clone(),
                        device: device.clone(),
                        peer_fingerprint: peer_fingerprint.clone(),
                        matched_next_cert,
                        scope,
                        locale: active_locale.clone(),
                    };

                    tokio::spawn(async move {
                        let _permit = permit;
                        match rt_clone
                            .dispatch_rpc(&ctx, frame.m, frame.p, frame.op)
                            .await
                        {
                            Ok(res) => send_ok_frame(&outbound_clone, &frame.id, res),
                            Err(err) => send_error_frame(&outbound_clone, &frame.id, err),
                        }
                    });
                }
                Message::Ping(_) | Message::Pong(_) => {
                    // Receiving any frame refreshes idle timeout automatically.
                }
                Message::Binary(_) => {
                    outbound.push_close(1003, "binary frames are not supported on /v2/ws");
                    break;
                }
                Message::Close(_) => {
                    outbound.push_close(1000, "client closed");
                    break;
                }
            }
        }

        rt.unregister_connection(&device.id, scope, &conn_id);
        rt.sync_spectate_watchers().await;
    }

    // Explicitly drop read half immediately so no further incoming frames are accepted.
    drop(ws_rx);
    outbound.push_close(1000, "session ended");
    if tokio::time::timeout(WRITER_DRAIN_TIMEOUT, &mut writer_task)
        .await
        .is_err()
    {
        writer_task.abort();
    }
}

fn send_ok_frame(outbound: &OutboundQueue, id: &str, r: serde_json::Value) {
    let frame = ServerFrame::Response {
        t: ResponseTag::Res,
        id: id.to_string(),
        ok: true,
        r: Some(r),
        e: None,
    };
    if let Ok(text) = serde_json::to_string(&frame) {
        outbound.push_frame(text, false);
    }
}

fn send_error_frame(outbound: &OutboundQueue, id: &str, e: ErrorBody) {
    let frame = ServerFrame::Response {
        t: ResponseTag::Res,
        id: id.to_string(),
        ok: false,
        r: None,
        e: Some(e),
    };
    if let Ok(text) = serde_json::to_string(&frame) {
        outbound.push_frame(text, false);
    }
}
