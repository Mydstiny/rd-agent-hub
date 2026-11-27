use crate::runtime::{HubRuntime, OutboundMsg, OutboundQueue, RequestContext, make_conn_id};
use crate::storage::DeviceRecord;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use hub_proto::{
    ClientFrame, ConnectionScope, ErrorBody, ErrorCode, HubHelloParams, MAX_INFLIGHT_REQUESTS,
    MAX_TEXT_FRAME_BYTES, MethodName, ResponseTag, ServerFrame,
};
use std::sync::Arc;
use tokio::sync::Semaphore;

pub async fn handle_ws_connection(
    rt: Arc<HubRuntime>,
    mut device: DeviceRecord,
    matched_next_cert: bool,
    socket: WebSocket,
) {
    let conn_id = make_conn_id();
    let outbound = Arc::new(OutboundQueue::new(rt.tuning.outbound_queue_cap));
    let (mut ws_tx, mut ws_rx) = socket.split();

    let writer_outbound = Arc::clone(&outbound);
    let ping_interval = rt.tuning.ws_ping_interval;
    let writer_task = tokio::spawn(async move {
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
        let next = match tokio::time::timeout(remaining, ws_rx.next()).await {
            Ok(Some(Ok(msg))) => msg,
            Ok(Some(Err(_))) | Ok(None) => {
                outbound.push_close(1000, "closed");
                break;
            }
            Err(_) => {
                outbound.push_close(1008, "hub.hello timeout");
                break;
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
                        &mut device,
                        matched_next_cert,
                        Arc::clone(&outbound),
                        hello_params,
                    )
                    .await
                {
                    Ok((res, scope, locale, replay_frames)) => {
                        active_scope = Some(scope);
                        active_locale = locale;
                        if let Ok(val) = serde_json::to_value(res) {
                            send_ok_frame(&outbound, &frame.id, val);
                        }
                        for ev_text in replay_frames {
                            outbound.push_frame(ev_text, false);
                        }
                        break;
                    }
                    Err(e) => {
                        send_error_frame(&outbound, &frame.id, e.into_error_body());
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

    // Phase 2: Main RPC loop with 60s idle timeout & 32 in-flight concurrency cap
    if let Some(scope) = active_scope {
        let inflight = Arc::new(Semaphore::new(MAX_INFLIGHT_REQUESTS));
        let idle_timeout = rt.tuning.ws_idle_timeout;

        loop {
            let next = match tokio::time::timeout(idle_timeout, ws_rx.next()).await {
                Ok(Some(Ok(msg))) => msg,
                Ok(Some(Err(_))) | Ok(None) => break,
                Err(_) => {
                    outbound.push_close(1001, "idle timeout");
                    break;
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
    }

    outbound.push_close(1000, "session ended");
    let _ = writer_task.await;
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
