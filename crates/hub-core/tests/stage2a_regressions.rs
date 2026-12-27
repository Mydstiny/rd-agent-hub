use async_trait::async_trait;
use hub_adapters::testing::echo::EchoAdapter;
use hub_adapters::{
    AdapterError, AdapterEvent, AdapterResult, AppliedConfig, ApprovalDecision, ConfigPatch,
    EnvSnapshot, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef, ListQuery, LiveSession,
    LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq, ProbeResult, QuestionAnswers,
    QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode, SpectateHandle, TurnRef, UserInput,
};
use hub_core::diagnostics::{collect_redacted_log_excerpts, sanitize_log_text};
#[cfg(unix)]
use hub_core::paths::resolve_within_roots;
use hub_core::paths::{HubPaths, write_private_file};
use hub_core::pki::{PkiManager, sha256_hex};
use hub_core::runtime::{HubRuntime, RequestContext, RuntimeTuning};
use hub_core::storage::{DeviceRecord, now_ms};
use hub_proto::{
    ApprovalKind, ApprovalOption, Capabilities, ConnectionScope, DeviceKind, DeviceRole, ErrorCode,
    HarnessId, HarnessState, Item, ItemPayload, ItemStatus, MethodName, ModeInfo, NormMode,
    NoticeCode, PairRevealRequest, PairStartRequest, PlanState, Quota, QuotaLimited, QuotaState,
    SessionConfig, SessionControl, SessionStatus, SessionUsage, TurnStatus, UserVia,
};
use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rd-hub-s2a-{label}-{}",
        ulid::Ulid::new().to_string().to_lowercase()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn fast_tuning() -> RuntimeTuning {
    RuntimeTuning {
        skip_login_env_capture: true,
        enable_maintenance_loop: false,
        interrupt_timeout: Duration::from_millis(120),
        idle_session_timeout: Duration::from_millis(50),
        ..RuntimeTuning::default()
    }
}

fn seed_device(rt: &HubRuntime, id: &str, name: &str, cap: Option<NormMode>) -> DeviceRecord {
    let now = now_ms();
    let rec = DeviceRecord {
        id: id.to_string(),
        name: name.to_string(),
        kind: DeviceKind::Phone,
        fingerprint: sha256_hex(format!("fp-{id}").as_bytes()),
        expires_at: now + 3600 * 1000,
        next_fingerprint: None,
        next_expires_at: None,
        role: DeviceRole::Operator,
        cap,
        created_at: now,
        last_seen_at: now,
        revoked: false,
    };
    rt.db.insert_device(&rec).unwrap();
    rec
}

fn make_ctx(dev: &DeviceRecord) -> RequestContext {
    RequestContext {
        conn_id: format!("conn-{}", dev.id),
        device: dev.clone(),
        peer_fingerprint: dev.fingerprint.clone(),
        matched_next_cert: false,
        scope: ConnectionScope::Full,
        locale: "en-US".to_string(),
    }
}

fn init_git_repo(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    let run = |args: &[&str]| {
        let st = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            st.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&st.stderr)
        );
    };
    run(&["init", "-b", "main"]);
    // Git for Windows turns autocrlf on system-wide; these tests compare file bytes.
    run(&["config", "core.autocrlf", "false"]);
    run(&["config", "user.email", "test@example.com"]);
    run(&["config", "user.name", "Test"]);
    fs::write(dir.join("README.md"), "hello\n").unwrap();
    run(&["add", "README.md"]);
    run(&["commit", "-m", "init"]);
}

/// Configurable mock harness adapter for deterministic Stage 2A regression tests.
struct MockAdapter {
    id: HarnessId,
    open_calls: Arc<AtomicUsize>,
    close_calls: Arc<AtomicUsize>,
    opened_cwds: Arc<Mutex<Vec<PathBuf>>>,
    desktop_sessions: Arc<Mutex<Vec<NativeSessionMeta>>>,
    /// Native ids `hidden_sessions` reports as not being user conversations.
    hidden_native: Arc<Mutex<Vec<String>>>,
    history_items: Arc<Mutex<Vec<Item>>>,
    fail_approval_answer: Arc<AtomicBool>,
    stuck_interrupt: Arc<AtomicBool>,
    send_events_on_turn: Arc<Mutex<VecDeque<Vec<AdapterEvent>>>>,
    drop_tx_after_send: Arc<AtomicBool>,
}

impl MockAdapter {
    fn new(id: HarnessId) -> Arc<Self> {
        Arc::new(Self {
            id,
            open_calls: Arc::new(AtomicUsize::new(0)),
            close_calls: Arc::new(AtomicUsize::new(0)),
            opened_cwds: Arc::new(Mutex::new(Vec::new())),
            desktop_sessions: Arc::new(Mutex::new(Vec::new())),
            hidden_native: Arc::new(Mutex::new(Vec::new())),
            history_items: Arc::new(Mutex::new(Vec::new())),
            fail_approval_answer: Arc::new(AtomicBool::new(false)),
            stuck_interrupt: Arc::new(AtomicBool::new(false)),
            send_events_on_turn: Arc::new(Mutex::new(VecDeque::new())),
            drop_tx_after_send: Arc::new(AtomicBool::new(false)),
        })
    }
}

struct MockLiveSession {
    native_id: String,
    tx: Option<mpsc::UnboundedSender<AdapterEvent>>,
    close_calls: Arc<AtomicUsize>,
    fail_approval_answer: Arc<AtomicBool>,
    stuck_interrupt: Arc<AtomicBool>,
    send_events_on_turn: Arc<Mutex<VecDeque<Vec<AdapterEvent>>>>,
    drop_tx_after_send: Arc<AtomicBool>,
    turn_counter: usize,
}

#[async_trait]
impl HarnessAdapter for MockAdapter {
    fn id(&self) -> HarnessId {
        self.id
    }

    async fn probe(&self, _env: &LoginEnv) -> ProbeResult {
        ProbeResult {
            id: self.id,
            installed: true,
            executable: Some(PathBuf::from("/usr/local/bin/mock-harness")),
            version: Some("1.0.0".to_string()),
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: Capabilities {
                modes: vec![
                    ModeInfo {
                        id: "ask".into(),
                        norm: NormMode::Ask,
                        rank: 1,
                        label_key: "mode.ask".into(),
                    },
                    ModeInfo {
                        id: "auto_edit".into(),
                        norm: NormMode::AutoEdit,
                        rank: 2,
                        label_key: "mode.auto_edit".into(),
                    },
                ],
                ..Capabilities::default()
            },
            models: Vec::new(),
        }
    }

    async fn list_sessions(&self, _q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        Ok(Page {
            items: self.desktop_sessions.lock().unwrap().clone(),
            next: None,
        })
    }

    async fn read_history(&self, _native_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: self.history_items.lock().unwrap().clone(),
            more: false,
        })
    }

    async fn hidden_sessions(&self, native_ids: &[String]) -> Vec<String> {
        let hidden = self.hidden_native.lock().unwrap();
        native_ids
            .iter()
            .filter(|id| hidden.contains(id))
            .cloned()
            .collect()
    }

    async fn open(
        &self,
        spec: OpenSpec,
        events: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<Box<dyn LiveSession>> {
        self.open_calls.fetch_add(1, Ordering::SeqCst);
        self.opened_cwds.lock().unwrap().push(spec.cwd.clone());
        // Simulate realistic startup delay so concurrent `session.take` calls overlap.
        tokio::time::sleep(Duration::from_millis(25)).await;
        let native_id = spec
            .native_id
            .unwrap_or_else(|| format!("mock_{}", ulid::Ulid::new()));
        Ok(Box::new(MockLiveSession {
            native_id,
            tx: Some(events),
            close_calls: Arc::clone(&self.close_calls),
            fail_approval_answer: Arc::clone(&self.fail_approval_answer),
            stuck_interrupt: Arc::clone(&self.stuck_interrupt),
            send_events_on_turn: Arc::clone(&self.send_events_on_turn),
            drop_tx_after_send: Arc::clone(&self.drop_tx_after_send),
            turn_counter: 0,
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        Ok(Vec::new())
    }

    async fn spectate(
        &self,
        _native_id: &str,
        _events: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<SpectateHandle> {
        Err(AdapterError::Unsupported("spectate".into()))
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: self.id,
                plan: Some("Mock".into()),
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::Ok,
                limited: None,
                reason: None,
            },
        })
    }

    async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
        Ok(EnvSnapshot::default())
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<hub_proto::ModelInfo>> {
        Ok(Vec::new())
    }

    async fn set_archived(&self, _native_id: &str, _archived: bool) -> AdapterResult<()> {
        Ok(())
    }

    async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
        Ok(String::new())
    }
}

#[async_trait]
impl LiveSession for MockLiveSession {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, _input: UserInput, _mode: SendMode) -> AdapterResult<TurnRef> {
        self.turn_counter += 1;
        let turn_id = format!("t_{}", self.turn_counter);
        let custom = self.send_events_on_turn.lock().unwrap().pop_front();
        if let Some(tx) = &self.tx {
            if let Some(evs) = custom {
                for ev in evs {
                    let _ = tx.send(ev);
                }
            } else {
                let ts = now_ms();
                let _ = tx.send(AdapterEvent::TurnStarted {
                    turn_id: turn_id.clone(),
                    index: self.turn_counter as u32,
                    started_at: ts,
                });
                let _ = tx.send(AdapterEvent::ItemStarted {
                    item: Item {
                        id: format!("msg_{}_{}", self.native_id, self.turn_counter),
                        turn: turn_id.clone(),
                        seq: 1, // Deliberately always 1 to test hub-core monotonic seq!
                        ts,
                        status: ItemStatus::Done,
                        agent: None,
                        payload: ItemPayload::Assistant {
                            text: "hello".into(),
                        },
                    },
                });
                let _ = tx.send(AdapterEvent::TurnCompleted {
                    turn_id: turn_id.clone(),
                    status: TurnStatus::Completed,
                    ended_at: ts + 5,
                });
            }
        }
        if self.drop_tx_after_send.load(Ordering::SeqCst) {
            self.tx = None;
        }
        Ok(TurnRef { turn_id })
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        if !self.stuck_interrupt.load(Ordering::SeqCst)
            && let Some(tx) = &self.tx
        {
            let _ = tx.send(AdapterEvent::TurnCompleted {
                turn_id: format!("t_{}", self.turn_counter),
                status: TurnStatus::Interrupted,
                ended_at: now_ms(),
            });
        }
        Ok(())
    }

    async fn answer_approval(
        &mut self,
        _approval_id: &str,
        _decision: ApprovalDecision,
    ) -> AdapterResult<()> {
        if self.fail_approval_answer.load(Ordering::SeqCst) {
            return Err(AdapterError::Protocol(
                "simulated approval write failure".into(),
            ));
        }
        Ok(())
    }

    async fn answer_question(
        &mut self,
        _question_id: &str,
        _answers: QuestionAnswers,
    ) -> AdapterResult<()> {
        Ok(())
    }

    async fn set_config(&mut self, _patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        Ok(AppliedConfig {
            config: SessionConfig {
                model: None,
                effort: None,
                mode: "ask".into(),
                norm: NormMode::Ask,
                fast: None,
            },
        })
    }

    async fn rename(&mut self, _title: &str) -> AdapterResult<()> {
        Ok(())
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        Ok(())
    }

    async fn fork(&mut self, _at_item: Option<ItemRef>) -> AdapterResult<NativeSessionMeta> {
        Err(AdapterError::Unsupported("fork".into()))
    }

    async fn rewind_conversation(&mut self, _to_turn: &TurnRef) -> AdapterResult<RewindOutcome> {
        Ok(RewindOutcome::InPlace)
    }

    async fn agent_items(&mut self, _agent_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    async fn background(&mut self) -> AdapterResult<hub_adapters::BgSnapshot> {
        Ok(hub_adapters::BgSnapshot::default())
    }

    async fn stop_background(&mut self, _id: &str) -> AdapterResult<()> {
        Ok(())
    }

    async fn native_queue(&mut self) -> AdapterResult<Vec<QueuedMessage>> {
        Ok(Vec::new())
    }

    async fn remove_native_queued(&mut self, _id: &str) -> AdapterResult<()> {
        Ok(())
    }

    async fn close(mut self: Box<Self>) -> AdapterResult<()> {
        self.close_calls.fetch_add(1, Ordering::SeqCst);
        self.tx = None;
        Ok(())
    }
}

#[tokio::test]
async fn p1_01_concurrent_duplicate_op_never_deadlocks_or_double_executes() {
    let base = make_temp_dir("p1-01");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);

    let params = json!({
        "harness": "codex",
        "root": proj.to_string_lossy(),
        "path": ".",
        "title": "Idem test"
    });

    let mut handles = Vec::new();
    for _ in 0..8 {
        let rt_c = Arc::clone(&rt);
        let ctx_c = ctx.clone();
        let p_c = params.clone();
        handles.push(tokio::spawn(async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                rt_c.dispatch_rpc(
                    &ctx_c,
                    MethodName::SessionCreate,
                    p_c,
                    Some("op_same_1".into()),
                ),
            )
            .await
            .expect("duplicate op must never deadlock")
            .unwrap()
        }));
    }

    let mut sids = Vec::new();
    for h in handles {
        let res = h.await.unwrap();
        sids.push(res["sid"].as_str().unwrap().to_string());
    }
    assert_eq!(mock.open_calls.load(Ordering::SeqCst), 1);
    assert!(sids.iter().all(|s| s == &sids[0]));
    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_02_monotonic_seq_item_patch_approval_rollback_and_per_device_cap() {
    let base = make_temp_dir("p1-02");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let dev_ask = seed_device(&rt, "dev_ask", "AskPhone", Some(NormMode::Ask));
    let ctx = make_ctx(&dev_ask);

    // 1. Register WS queue for dev_ask and verify hub.updated preserves its effective cap (`ask`)
    let q = Arc::new(hub_core::runtime::OutboundQueue::new(64));
    let (cancel_tx, _cancel_rx) = tokio::sync::watch::channel(false);
    let mut dev_mut = dev_ask.clone();
    rt.handle_hub_hello(
        "c1",
        "req_hello",
        &mut dev_mut,
        &dev_ask.fingerprint,
        false,
        Arc::clone(&q),
        cancel_tx,
        serde_json::from_value(json!({
            "protocol": { "min": 2, "max": 2 },
            "client": { "app": "test", "version": "1", "device": "Phone", "locale": "en" },
            "scope": "full"
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    // First frame MUST be the hub.hello response!
    let first_msg = q.pop().await.unwrap();
    let first_text = match first_msg {
        hub_core::runtime::OutboundMsg::Frame { text, .. } => text,
        _ => panic!("expected hello response frame"),
    };
    let hello_json: serde_json::Value = serde_json::from_str(&first_text).unwrap();
    assert_eq!(hello_json["id"], "req_hello");
    assert_eq!(hello_json["r"]["hub"]["cap"], "ask");

    // Global cap changes to full -> dev_ask must STILL receive effective cap `ask` in hub.updated!
    rt.set_global_cap(NormMode::Full).unwrap();
    let ev_msg = q.pop().await.unwrap();
    let ev_text = match ev_msg {
        hub_core::runtime::OutboundMsg::Frame { text, .. } => text,
        _ => panic!("expected hub.updated event"),
    };
    let ev_json: serde_json::Value = serde_json::from_str(&ev_text).unwrap();
    assert_eq!(ev_json["k"], "hub.updated");
    assert_eq!(ev_json["d"]["hub"]["cap"], "ask");

    // 2. Verify monotonic item.seq across release -> take + ItemUpdated SQLite persistence + Approval failure rollback
    let created = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({
                "harness": "codex",
                "root": proj.to_string_lossy(),
                "path": ".",
                "config": { "mode": "ask" }
            }),
            Some("op_c1".into()),
        )
        .await
        .unwrap();
    let sid = created["sid"].as_str().unwrap().to_string();

    // Queue custom turn events: Assistant item + ItemUpdated patch + ApprovalRequested
    let ts = now_ms();
    mock.send_events_on_turn.lock().unwrap().push_back(vec![
        AdapterEvent::TurnStarted {
            turn_id: "t_1".into(),
            index: 1,
            started_at: ts,
        },
        AdapterEvent::ItemStarted {
            item: Item {
                id: "plan_1".into(),
                turn: "t_1".into(),
                seq: 1,
                ts,
                status: ItemStatus::Running,
                agent: None,
                payload: ItemPayload::Plan {
                    markdown: "v1".into(),
                    state: PlanState::Proposed,
                },
            },
        },
        AdapterEvent::ItemUpdated {
            id: "plan_1".into(),
            patch: json!({ "markdown": "v2-patched", "state": "approved" }),
        },
        AdapterEvent::ApprovalRequested {
            item_id: "app_item_1".into(),
            turn_id: "t_1".into(),
            approval_id: "app_1".into(),
            akind: ApprovalKind::Command,
            title: "Run cmd".into(),
            body: "ls".into(),
            preview: None,
            options: vec![ApprovalOption::Allow, ApprovalOption::Deny],
        },
    ]);
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "go" }, "when": "now" }),
        Some("op_t1".into()),
    )
    .await
    .unwrap();
    // Wait for TurnStarted / ItemUpdated / ApprovalRequested to be pumped
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Verify ItemUpdated persisted to SQLite
    let patched = rt.db.get_item("plan_1").unwrap().unwrap();
    match patched.payload {
        ItemPayload::Plan {
            markdown, state, ..
        } => {
            assert_eq!(markdown, "v2-patched");
            assert_eq!(state, hub_proto::PlanState::Approved);
        }
        other => panic!("unexpected payload: {other:?}"),
    }

    // Verify approval.answer propagates adapter error and does NOT mark approval resolved!
    mock.fail_approval_answer.store(true, Ordering::SeqCst);
    let err = rt
        .dispatch_rpc(
            &ctx,
            MethodName::ApprovalAnswer,
            json!({ "sid": sid, "approvalId": "app_1", "decision": "allow" }),
            Some("op_app_fail".into()),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::HarnessProtocolError);
    // Retry with adapter healthy succeeds (state was rolled back cleanly!)
    mock.fail_approval_answer.store(false, Ordering::SeqCst);
    let ok = rt
        .dispatch_rpc(
            &ctx,
            MethodName::ApprovalAnswer,
            json!({ "sid": sid, "approvalId": "app_1", "decision": "allow" }),
            Some("op_app_ok".into()),
        )
        .await
        .unwrap();
    assert_eq!(ok["state"], "allowed");

    // Interrupt turn, release (verifying close()), re-take, send second turn, verify monotonic item.seq!
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnInterrupt,
        json!({ "sid": sid }),
        Some("op_int1".into()),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;

    let before_close = mock.close_calls.load(Ordering::SeqCst);
    // The interrupted turn ends a moment later; under load (Windows, the whole file in parallel) 60 ms was not
    // always enough, so the release is retried while the session still reports a running turn.
    let mut released = None;
    for attempt in 0..40 {
        let op = format!("op_rel1_{attempt}");
        match rt
            .dispatch_rpc(
                &ctx,
                MethodName::SessionRelease,
                json!({ "sid": sid }),
                Some(op),
            )
            .await
        {
            Ok(v) => {
                released = Some(v);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
    released.expect("session released once the interrupted turn ended");
    assert_eq!(mock.close_calls.load(Ordering::SeqCst), before_close + 1);

    rt.dispatch_rpc(
        &ctx,
        MethodName::SessionTake,
        json!({ "sid": sid }),
        Some("op_take1".into()),
    )
    .await
    .unwrap();
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "second" }, "when": "now" }),
        Some("op_t2".into()),
    )
    .await
    .unwrap();
    // Wait for TurnCompleted of the second turn to be persisted
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let items_now = rt.db.list_all_items(&sid).unwrap();
        let snap = rt
            .dispatch_rpc(&ctx, MethodName::SessionRead, json!({ "sid": sid }), None)
            .await
            .unwrap();
        if items_now.len() >= 3 && snap["session"]["status"] == "idle" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for turn 2 items + idle: items={} snap={snap}",
            items_now.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let items = rt.db.list_all_items(&sid).unwrap();
    assert!(items.len() >= 3);
    for pair in items.windows(2) {
        assert!(
            pair[1].seq > pair[0].seq,
            "item.seq must be strictly monotonic across release/take: {} -> {}",
            pair[0].seq,
            pair[1].seq
        );
    }

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_03_sync_local_sessions_and_history_fallback() {
    let base = make_temp_dir("p1-03");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    mock.desktop_sessions
        .lock()
        .unwrap()
        .push(NativeSessionMeta {
            native_id: "desktop-native-1".into(),
            cwd: proj.clone(),
            title: Some("Desktop Chat".into()),
            created_at: now_ms() - 5000,
            updated_at: now_ms(),
            turn_count: 1,
            config: SessionConfig {
                model: None,
                effort: None,
                mode: "ask".into(),
                norm: NormMode::Ask,
                fast: None,
            },
            archived: false,
            app: None,
        });
    mock.history_items.lock().unwrap().push(Item {
        id: "hist_1".into(),
        turn: "t_hist".into(),
        seq: 1,
        ts: now_ms(),
        status: ItemStatus::Done,
        agent: None,
        payload: ItemPayload::User {
            text: "from desktop".into(),
            attachments: Vec::new(),
            refs: Vec::new(),
            via: UserVia::Desktop,
            device: None,
        },
    });

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);

    let synced = rt.sync_local_sessions().await.unwrap();
    assert_eq!(synced, 1);
    let sessions = rt.list_sessions_summary().unwrap();
    assert_eq!(sessions.len(), 1);
    let sid = sessions[0].sid.clone();
    assert!(sid.starts_with("h_") && sid.len() == 22);

    // Reading before any local DB items should lazily hydrate via adapter.read_history
    let read = rt
        .dispatch_rpc(&ctx, MethodName::SessionRead, json!({ "sid": sid }), None)
        .await
        .unwrap();
    assert_eq!(read["items"].as_array().unwrap().len(), 1);
    assert_eq!(read["items"][0]["text"], "from desktop");

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

fn desktop_meta(native_id: &str, cwd: &Path, title: &str) -> NativeSessionMeta {
    NativeSessionMeta {
        native_id: native_id.into(),
        cwd: cwd.to_path_buf(),
        title: Some(title.into()),
        created_at: now_ms() - 5000,
        updated_at: now_ms(),
        turn_count: 1,
        config: SessionConfig {
            model: None,
            effort: None,
            mode: "ask".into(),
            norm: NormMode::Ask,
            fast: None,
        },
        archived: false,
        app: None,
    }
}

/// A device that connects before the first look at the engines is told what was found, once.
#[tokio::test]
async fn found_engines_are_announced_when_they_change() {
    let base = make_temp_dir("engines-announced");
    let mock = MockAdapter::new(HarnessId::Codex);
    let paths = HubPaths::from_root(base.join("hub"));
    let rt = HubRuntime::start_with_adapters(paths, fast_tuning(), vec![mock])
        .await
        .unwrap();
    let announced = |rt: &HubRuntime| {
        rt.db
            .events_since(0)
            .unwrap()
            .unwrap_or_default()
            .into_iter()
            .filter(|ev| ev.kind == hub_proto::EventKind::HarnessUpdated)
            .filter(|ev| ev.body["harness"]["id"] == json!("codex"))
            .count()
    };
    assert_eq!(announced(&rt), 1);
    rt.refresh_probes().await;
    assert_eq!(announced(&rt), 1, "nothing changed");

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

/// Choosing the command line or the desktop app hides the other one's conversations, keeps those of
/// unknown origin, and choosing both brings them back.
#[tokio::test]
async fn source_choice_filters_the_session_list() {
    use hub_proto::{HarnessApp, HarnessSource};
    let base = make_temp_dir("source-choice");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    for (id, app) in [
        ("cli", Some(HarnessApp::Cli)),
        ("desk", Some(HarnessApp::Desktop)),
        ("old", None),
    ] {
        let mut meta = desktop_meta(id, &proj, id);
        meta.app = app;
        mock.desktop_sessions.lock().unwrap().push(meta);
    }
    let paths = HubPaths::from_root(base.join("hub"));
    let rt = HubRuntime::start_with_adapters(paths, fast_tuning(), vec![mock.clone()])
        .await
        .unwrap();
    rt.add_root(&proj).unwrap();
    rt.sync_local_sessions().await.unwrap();
    let ctx = make_ctx(&seed_device(&rt, "source", "Pad", None));

    for (n, source, want) in [
        (0, HarnessSource::Both, vec!["cli", "desk", "old"]),
        (1, HarnessSource::Cli, vec!["cli", "old"]),
        (2, HarnessSource::Desktop, vec!["desk", "old"]),
        (3, HarnessSource::Both, vec!["cli", "desk", "old"]),
    ] {
        let set = rt
            .dispatch_rpc(
                &ctx,
                MethodName::HarnessSetSource,
                json!({ "harness": "codex", "source": source }),
                Some(format!("op-source-{n}")),
            )
            .await
            .unwrap();
        assert_eq!(set["harness"]["source"], json!(source));
        let listed = rt
            .dispatch_rpc(&ctx, MethodName::SessionList, json!({}), None)
            .await
            .unwrap();
        let mut titles: Vec<&str> = listed["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["title"].as_str().unwrap())
            .collect();
        titles.sort_unstable();
        assert_eq!(titles, want, "{source:?}");
    }

    // One the Hub holds stays visible, and letting go of it is told to the devices that show it.
    let sid = rt
        .db
        .find_session_by_native(HarnessId::Codex, "cli")
        .unwrap()
        .unwrap()
        .sid;
    for (op, method, params) in [
        ("take", MethodName::SessionTake, json!({ "sid": sid })),
        (
            "hide",
            MethodName::HarnessSetSource,
            json!({ "harness": "codex", "source": "desktop" }),
        ),
    ] {
        rt.dispatch_rpc(&ctx, method, params, Some(format!("op-let-go-{op}")))
            .await
            .unwrap();
    }
    let since = rt.db.current_event_seq().unwrap();
    rt.dispatch_rpc(
        &ctx,
        MethodName::SessionRelease,
        json!({ "sid": sid }),
        Some("op-let-go-release".into()),
    )
    .await
    .unwrap();
    let told = rt.db.events_since(since).unwrap().unwrap();
    assert!(
        told.iter()
            .any(|e| e.kind == hub_proto::EventKind::SessionUpserted
                && e.body["session"]["sid"] == json!(sid)
                && e.body["session"]["control"] == "resumable"),
        "{told:?}"
    );

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

/// Codex guardian reviewers and spawned subagents that older listings cached (titled with the
/// injected AGENTS.md text) leave the session list on the next sync; real sessions that merely
/// dropped out of the listing, or that the harness cannot place, stay.
#[tokio::test]
async fn sync_drops_cached_sessions_the_harness_hides() {
    let base = make_temp_dir("hidden-sync");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    {
        let mut listed = mock.desktop_sessions.lock().unwrap();
        listed.push(desktop_meta("real", &proj, "Fix the FFT window"));
        listed.push(desktop_meta("old-real", &proj, "Older chat"));
        listed.push(desktop_meta(
            "guardian",
            &proj,
            "# AGENTS.md instructions for /work",
        ));
    }
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    assert_eq!(rt.sync_local_sessions().await.unwrap(), 3);
    let guardian_sid = rt
        .db
        .find_session_by_native(HarnessId::Codex, "guardian")
        .unwrap()
        .unwrap()
        .sid;
    let since = rt.db.current_event_seq().unwrap();

    // The fixed listing leaves out the guardian thread and, say, an old session past its page.
    mock.desktop_sessions
        .lock()
        .unwrap()
        .retain(|m| m.native_id == "real");
    mock.hidden_native
        .lock()
        .unwrap()
        .extend(["guardian".to_string(), "real".to_string()]);
    rt.sync_local_sessions().await.unwrap();

    let mut left: Vec<String> = rt
        .list_sessions_summary()
        .unwrap()
        .into_iter()
        .map(|s| s.title)
        .collect();
    left.sort();
    assert_eq!(left, vec!["Fix the FFT window", "Older chat"]);
    assert!(
        rt.db
            .find_session_by_native(HarnessId::Codex, "guardian")
            .unwrap()
            .is_none()
    );
    let removed: Vec<String> = rt
        .db
        .events_since(since)
        .unwrap()
        .unwrap_or_default()
        .into_iter()
        .filter(|ev| ev.kind == hub_proto::EventKind::SessionRemoved)
        .map(|ev| ev.body["sid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(removed, vec![guardian_sid]);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

/// A desktop session whose cache only ever received hub-side rows (external-activity notices, an
/// older partial hydration, rows from an outdated parser) gets its full history from the harness.
async fn start_external_history_runtime(
    label: &str,
    history_len: usize,
    base_ts: i64,
) -> (PathBuf, Arc<HubRuntime>, RequestContext, String) {
    let base = make_temp_dir(label);
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    mock.desktop_sessions
        .lock()
        .unwrap()
        .push(NativeSessionMeta {
            native_id: "desktop-native-ext".into(),
            cwd: proj.clone(),
            title: Some("External".into()),
            created_at: base_ts,
            updated_at: base_ts + 100_000,
            turn_count: 1,
            config: SessionConfig {
                model: None,
                effort: None,
                mode: "ask".into(),
                norm: NormMode::Ask,
                fast: None,
            },
            archived: false,
            app: None,
        });
    {
        let mut hist = mock.history_items.lock().unwrap();
        for i in 1..=history_len {
            hist.push(Item {
                id: format!("h{i}"),
                turn: "turn_1".into(),
                seq: i as u64,
                ts: base_ts + i as i64 * 1000,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::Assistant {
                    text: format!("history {i}"),
                },
            });
        }
    }
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);
    assert_eq!(rt.sync_local_sessions().await.unwrap(), 1);
    let sid = rt.list_sessions_summary().unwrap()[0].sid.clone();
    (base, rt, ctx, sid)
}

fn notice_item(id: &str, seq: u64, ts: i64, code: NoticeCode) -> Item {
    Item {
        id: id.into(),
        turn: String::new(),
        seq,
        ts,
        status: ItemStatus::Done,
        agent: None,
        payload: ItemPayload::Notice {
            level: hub_proto::NoticeLevel::Info,
            code,
            data: None,
        },
    }
}

fn item_ids(read: &serde_json::Value) -> Vec<String> {
    read["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn external_session_with_only_notices_is_hydrated_and_pages_back() {
    let base_ts = now_ms() - 3_600_000;
    let (base, rt, ctx, sid) = start_external_history_runtime("ext-notices", 10, base_ts).await;
    // Desktop activity was noticed before anyone opened the session: the cache holds notices only.
    rt.db
        .upsert_item(
            &sid,
            &notice_item("n_started", 1, base_ts + 5500, NoticeCode::ExternalStarted),
        )
        .unwrap();
    rt.db
        .upsert_item(
            &sid,
            &notice_item(
                "n_finished",
                2,
                base_ts + 60_000,
                NoticeCode::ExternalFinished,
            ),
        )
        .unwrap();

    let read = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "limit": 4 }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(item_ids(&read), ["h8", "h9", "h10", "n_finished"]);
    assert_eq!(read["more"], true);

    // History comes first, the earlier notice sits between the items around its time.
    let all = rt.db.list_all_items(&sid).unwrap();
    let order: Vec<&str> = all.iter().map(|it| it.id.as_str()).collect();
    assert_eq!(
        order,
        [
            "h1",
            "h2",
            "h3",
            "h4",
            "h5",
            "n_started",
            "h6",
            "h7",
            "h8",
            "h9",
            "h10",
            "n_finished"
        ]
    );
    assert!(all.windows(2).all(|w| w[0].seq < w[1].seq));

    // "Load earlier" pages back through the whole history.
    let oldest = read["items"][0]["seq"].as_u64().unwrap();
    let page2 = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "limit": 4, "before": oldest }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(item_ids(&page2), ["h5", "n_started", "h6", "h7"]);
    assert_eq!(page2["more"], true);
    let oldest = page2["items"][0]["seq"].as_u64().unwrap();
    let page3 = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "limit": 4, "before": oldest }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(item_ids(&page3), ["h1", "h2", "h3", "h4"]);
    assert_eq!(page3["more"], false);

    // A later open with an unchanged source does not rewrite anything and returns the same page.
    let again = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "limit": 4 }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(item_ids(&again), ["h8", "h9", "h10", "n_finished"]);
    assert_eq!(again["items"][0]["seq"], read["items"][0]["seq"]);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn partially_hydrated_external_session_maps_old_cursor_to_older_history() {
    let base_ts = now_ms() - 3_600_000;
    let (base, rt, ctx, sid) = start_external_history_runtime("ext-partial", 10, base_ts).await;
    // State left by the old lazy hydration: notices first, then only the latest page of history,
    // plus a row an older parser produced that the current parser drops.
    rt.db
        .upsert_item(
            &sid,
            &notice_item("n_started", 1, base_ts + 5500, NoticeCode::ExternalStarted),
        )
        .unwrap();
    rt.db
        .upsert_item(
            &sid,
            &notice_item(
                "n_finished",
                2,
                base_ts + 60_000,
                NoticeCode::ExternalFinished,
            ),
        )
        .unwrap();
    for (seq, id) in [(3u64, "h9"), (4, "h10")] {
        let n: i64 = id[1..].parse().unwrap();
        rt.db
            .upsert_item(
                &sid,
                &Item {
                    id: id.into(),
                    turn: "turn_1".into(),
                    seq,
                    ts: base_ts + n * 1000,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Assistant {
                        text: format!("history {n}"),
                    },
                },
            )
            .unwrap();
    }
    rt.db
        .upsert_item(
            &sid,
            &Item {
                id: "stale_injected".into(),
                turn: "turn_1".into(),
                seq: 5,
                ts: base_ts + 9500,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::User {
                    text: "# AGENTS.md instructions for /x".into(),
                    attachments: Vec::new(),
                    refs: Vec::new(),
                    via: UserVia::Desktop,
                    device: None,
                },
            },
        )
        .unwrap();

    // The phone still holds h9 (old seq 3) and asks for what came before it.
    let page = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "limit": 4, "before": 3 }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(item_ids(&page), ["n_started", "h6", "h7", "h8"]);
    assert_eq!(page["more"], true);

    let all = rt.db.list_all_items(&sid).unwrap();
    assert_eq!(all.len(), 12);
    assert!(all.iter().all(|it| it.id != "stale_injected"));
    let latest = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "limit": 3 }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(item_ids(&latest), ["h9", "h10", "n_finished"]);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_04_p1_05_subcap_idle_eviction_crash_recovery_interrupt_timeout_and_zombie_reset() {
    let base = make_temp_dir("p1-04-05");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let claude = MockAdapter::new(HarnessId::Claude);
    claude.stuck_interrupt.store(true, Ordering::SeqCst);

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![claude.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);

    // 1. 6-process per-engine sub-cap for Claude (7th evicts oldest idle and calls close())
    let mut sids = Vec::new();
    for i in 0..7 {
        let res = rt
            .dispatch_rpc(
                &ctx,
                MethodName::SessionCreate,
                json!({ "harness": "claude", "root": proj.to_string_lossy(), "path": ".", "title": format!("C{i}") }),
                Some(format!("op_cl_{i}")),
            )
            .await
            .unwrap();
        sids.push(res["sid"].as_str().unwrap().to_string());
    }
    assert_eq!(rt.managed_session_count().await, 6);
    assert!(claude.close_calls.load(Ordering::SeqCst) >= 1);

    // 2. Idle eviction (configured to 50ms in fast_tuning)
    tokio::time::sleep(Duration::from_millis(80)).await;
    let evicted = rt
        .evict_idle_managed_sessions(Duration::from_millis(50))
        .await;
    assert_eq!(evicted, 6);
    assert_eq!(rt.managed_session_count().await, 0);

    // 3. Concurrent session.take on same sid opens only 1 live process
    let target_sid = sids[0].clone();
    let before_opens = claude.open_calls.load(Ordering::SeqCst);
    let mut take_handles = Vec::new();
    for i in 0..4 {
        let rt_c = Arc::clone(&rt);
        let ctx_c = ctx.clone();
        let s_c = target_sid.clone();
        take_handles.push(tokio::spawn(async move {
            rt_c.dispatch_rpc(
                &ctx_c,
                MethodName::SessionTake,
                json!({ "sid": s_c }),
                Some(format!("op_tk_{i}")),
            )
            .await
            .unwrap()
        }));
    }
    for h in take_handles {
        h.await.unwrap();
    }
    assert_eq!(claude.open_calls.load(Ordering::SeqCst), before_opens + 1);

    // 4. Interrupt timeout notice (120ms configured)
    claude
        .send_events_on_turn
        .lock()
        .unwrap()
        .push_back(vec![AdapterEvent::TurnStarted {
            turn_id: "t_stuck".into(),
            index: 1,
            started_at: now_ms(),
        }]);
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": target_sid, "input": { "text": "hang" }, "when": "now" }),
        Some("op_hang".into()),
    )
    .await
    .unwrap();
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnInterrupt,
        json!({ "sid": target_sid }),
        Some("op_int_hang".into()),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(220)).await;
    let items = rt.db.list_all_items(&target_sid).unwrap();
    assert!(items.iter().any(|i| matches!(
        i.payload,
        ItemPayload::Notice {
            code: NoticeCode::InterruptTimeout,
            ..
        }
    )));

    // 5. Unexpected EOF (process crash) marks turn Failed, cancels pending approval, downgrades to resumable
    let crash_res = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "claude", "root": proj.to_string_lossy(), "path": ".", "title": "Crasher" }),
            Some("op_crash_create".into()),
        )
        .await
        .unwrap();
    let crash_sid = crash_res["sid"].as_str().unwrap().to_string();
    claude.drop_tx_after_send.store(true, Ordering::SeqCst);
    claude.send_events_on_turn.lock().unwrap().push_back(vec![
        AdapterEvent::TurnStarted {
            turn_id: "t_crash".into(),
            index: 1,
            started_at: now_ms(),
        },
        AdapterEvent::ApprovalRequested {
            item_id: "app_crash_it".into(),
            turn_id: "t_crash".into(),
            approval_id: "app_crash".into(),
            akind: ApprovalKind::Command,
            title: "Cmd".into(),
            body: "rm".into(),
            preview: None,
            options: vec![ApprovalOption::Allow],
        },
    ]);
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": crash_sid, "input": { "text": "boom" }, "when": "now" }),
        Some("op_crash_send".into()),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let crashed_row = rt.db.get_session(&crash_sid).unwrap().unwrap();
    assert_eq!(crashed_row.summary.control, SessionControl::Resumable);
    assert_eq!(crashed_row.summary.status, SessionStatus::Error);
    assert_eq!(crashed_row.summary.pending.approvals, 0);
    let turns = rt.db.list_turns(&crash_sid).unwrap();
    assert_eq!(turns.last().unwrap().status, TurnStatus::Failed);

    // 6. Zombie session reset on startup
    let mut zombie = crashed_row.summary.clone();
    zombie.control = SessionControl::Managed;
    zombie.status = SessionStatus::Running;
    rt.db
        .upsert_session(&crashed_row.native_id, &zombie, false)
        .unwrap();
    let reset_count = rt.db.reset_zombie_sessions().unwrap();
    assert!(reset_count >= 1);
    let after_reset = rt.db.get_session(&crash_sid).unwrap().unwrap();
    assert_eq!(after_reset.summary.control, SessionControl::Resumable);
    assert_eq!(after_reset.summary.status, SessionStatus::Idle);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_07_handoff_opens_target_directly_in_reused_worktree_cwd() {
    let base = make_temp_dir("p1-07");
    let proj = base.join("repo");
    init_git_repo(&proj);
    let src_adapter = MockAdapter::new(HarnessId::Codex);
    let dst_adapter = MockAdapter::new(HarnessId::Claude);

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![src_adapter.clone(), dst_adapter.clone()],
    )
    .await
    .unwrap();
    rt.set_worktree_dir(base.join("wts").to_string_lossy().into_owned())
        .unwrap();
    rt.add_root(&proj).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);

    let created = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({
                "harness": "codex",
                "root": proj.to_string_lossy(),
                "path": ".",
                "worktree": { "enabled": true, "branch": "agent/p107-wt", "base": "main" }
            }),
            Some("op_wt_src".into()),
        )
        .await
        .unwrap();
    let src_sid = created["sid"].as_str().unwrap().to_string();
    let wt_info = rt.db.get_session_worktree_info(&src_sid).unwrap().unwrap();

    let handoff = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionHandoff,
            json!({
                "sid": src_sid,
                "to": "claude",
                "carry": { "summary": true, "worktree": true, "todos": false }
            }),
            Some("op_wt_handoff".into()),
        )
        .await
        .unwrap();
    let dst_sid = handoff["sid"].as_str().unwrap().to_string();
    let dst_cwds = dst_adapter.opened_cwds.lock().unwrap().clone();
    assert_eq!(dst_cwds.len(), 1);
    assert_eq!(
        fs::canonicalize(&dst_cwds[0]).unwrap(),
        fs::canonicalize(&wt_info.path).unwrap(),
        "target adapter must be opened directly in the carried worktree cwd"
    );
    assert!(rt.db.get_session_worktree_info(&dst_sid).unwrap().is_some());

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_08_checkpoint_subdir_spaces_pruning_and_auto_take() {
    let base = make_temp_dir("p1-08");
    let repo = base.join("repo");
    init_git_repo(&repo);
    let subdir = repo.join("packages").join("app");
    fs::create_dir_all(&subdir).unwrap();
    fs::write(subdir.join("keep.txt"), "v1\n").unwrap();

    let mock = MockAdapter::new(HarnessId::Codex);
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&repo).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);

    // Create session rooted in a subdirectory of the git repo
    let created = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "codex", "root": repo.to_string_lossy(), "path": "packages/app" }),
            Some("op_sub_c".into()),
        )
        .await
        .unwrap();
    let sid = created["sid"].as_str().unwrap().to_string();

    // Send turn 1 (records checkpoint before space-named file exists)
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "t1" }, "when": "now" }),
        Some("op_sub_t1".into()),
    )
    .await
    .unwrap();
    // Wait for TurnCompleted + git refresh to transition session back to idle
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let snap = rt
            .dispatch_rpc(&ctx, MethodName::SessionRead, json!({ "sid": sid }), None)
            .await
            .unwrap();
        let turn_done = snap["turns"]
            .as_array()
            .is_some_and(|ts| ts.iter().any(|t| t["status"] == "completed"));
        if turn_done && snap["session"]["status"] == "idle" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for turn 1 to settle idle: {snap}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Create a file with spaces & unicode after checkpoint 1
    let added_file = subdir.join("hello world 中文.txt");
    fs::write(&added_file, "should be removed by restore\n").unwrap();
    fs::write(subdir.join("keep.txt"), "v2\n").unwrap();

    // Release session so it is `resumable` — restore with conversation=true must auto-take!
    rt.dispatch_rpc(
        &ctx,
        MethodName::SessionRelease,
        json!({ "sid": sid }),
        Some("op_sub_rel".into()),
    )
    .await
    .unwrap();

    let cps = rt
        .dispatch_rpc(
            &ctx,
            MethodName::CheckpointList,
            json!({ "sid": sid }),
            None,
        )
        .await
        .unwrap();
    let cp_id = cps["checkpoints"][0]["id"].as_str().unwrap().to_string();

    let restored = rt
        .dispatch_rpc(
            &ctx,
            MethodName::CheckpointRestore,
            json!({ "sid": sid, "id": cp_id, "code": true, "conversation": true }),
            Some("op_sub_rest".into()),
        )
        .await
        .unwrap();
    assert_eq!(restored["restored"]["code"], true);
    assert_eq!(restored["restored"]["conversation"], true);
    assert!(
        !added_file.exists(),
        "file with spaces/unicode added after checkpoint must be deleted via -z toplevel diff"
    );
    assert_eq!(fs::read_to_string(subdir.join("keep.txt")).unwrap(), "v1\n");

    // Non-git directory returns CHECKPOINT_UNAVAILABLE for checkpoint.list (P3-03)
    let non_git = base.join("plain");
    fs::create_dir_all(&non_git).unwrap();
    rt.add_root(&non_git).unwrap();
    let ng = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "codex", "root": non_git.to_string_lossy(), "path": "." }),
            Some("op_ng_c".into()),
        )
        .await
        .unwrap();
    let ng_err = rt
        .dispatch_rpc(
            &ctx,
            MethodName::CheckpointList,
            json!({ "sid": ng["sid"] }),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(ng_err.code, ErrorCode::CheckpointUnavailable);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_09_usage_delta_dedup_enriched_quotas_and_rate_limit_notice() {
    let base = make_temp_dir("p1-09");
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let mock = MockAdapter::new(HarnessId::Codex);
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev);

    let created = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "codex", "root": proj.to_string_lossy(), "path": "." }),
            Some("op_u_c".into()),
        )
        .await
        .unwrap();
    let sid = created["sid"].as_str().unwrap().to_string();

    // Send cumulative UsageUpdated (1000 -> 1500 -> 1500) + QuotaUpdated with limited
    mock.send_events_on_turn.lock().unwrap().push_back(vec![
        AdapterEvent::TurnStarted {
            turn_id: "t_u1".into(),
            index: 1,
            started_at: now_ms(),
        },
        AdapterEvent::UsageUpdated {
            usage: SessionUsage {
                tokens: Some(1000),
                cost_usd: Some(0.10),
                context_used: 0,
                context_window: 200_000,
            },
        },
        AdapterEvent::UsageUpdated {
            usage: SessionUsage {
                tokens: Some(1500),
                cost_usd: Some(0.15),
                context_used: 0,
                context_window: 200_000,
            },
        },
        AdapterEvent::UsageUpdated {
            usage: SessionUsage {
                tokens: Some(1500),
                cost_usd: Some(0.15),
                context_used: 0,
                context_window: 200_000,
            },
        },
        AdapterEvent::QuotaUpdated {
            quota: Quota {
                harness: HarnessId::Codex,
                plan: Some("Plus".into()),
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::Ok,
                limited: Some(QuotaLimited {
                    resets_at: Some(now_ms() + 60_000),
                }),
                reason: None,
            },
        },
    ]);
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "usage" }, "when": "now" }),
        Some("op_u_t1".into()),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Verify daily usage recorded delta = 1500 (NOT 1000 + 1500 + 1500 = 4000!)
    let quotas = rt.list_quotas().unwrap();
    let codex_q = quotas
        .iter()
        .find(|q| q.harness == HarnessId::Codex)
        .unwrap();
    assert_eq!(codex_q.usage.as_ref().unwrap().tokens_today, 1500);

    // Verify hub.state also returns enriched quotas
    let st = rt
        .dispatch_rpc(&ctx, MethodName::HubState, json!({}), None)
        .await
        .unwrap();
    let q_arr = st["quotas"].as_array().unwrap();
    let q_entry = q_arr.iter().find(|q| q["harness"] == "codex").unwrap();
    assert_eq!(q_entry["usage"]["tokensToday"], 1500);

    // Verify usage_limited notice was emitted on running session
    let items = rt.db.list_all_items(&sid).unwrap();
    assert!(items.iter().any(|i| matches!(
        i.payload,
        ItemPayload::Notice {
            code: NoticeCode::UsageLimited,
            ..
        }
    )));

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
async fn p1_10_p1_11_p2_p3_diagnostics_pairing_blobs_paths_git_and_pki() {
    // 1. P1-10: Multiple tokens on one line, paths, 64-hex hashes, SAS all redacted
    let raw = "auth Bearer tok1 and Bearer tok2 sk-secret1 sk-secret2 sas=123456 hash=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef path=/Users/alice/secret/repo/file.rs rdhub://pair?d=secret123";
    let clean = sanitize_log_text(raw);
    for forbidden in [
        "tok1",
        "tok2",
        "secret1",
        "secret2",
        "123456",
        "0123456789abcdef0123456789abcdef",
        "/Users/alice",
        "secret123",
    ] {
        assert!(
            !clean.contains(forbidden),
            "sanitized log leaked '{forbidden}': {clean}"
        );
    }

    // 2. P1-10: collect_redacted_log_excerpts ignores non-hub.log files & ZIP export works
    let base = make_temp_dir("p1-10-11");
    let paths = HubPaths::from_root(base.join("hub"));
    let rt = HubRuntime::start_with_adapters(
        paths.clone(),
        fast_tuning(),
        vec![Arc::new(EchoAdapter::new())],
    )
    .await
    .unwrap();
    write_private_file(
        &paths.logs_dir().join("hub.log.2026-11-27"),
        b"hello Bearer abc\n",
    )
    .unwrap();
    write_private_file(
        &paths.logs_dir().join("diagnostics.json"),
        b"should-not-be-bundled",
    )
    .unwrap();
    let logs = collect_redacted_log_excerpts(&paths);
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].filename, "hub.log.2026-11-27");
    let zip_out = base.join("diag.zip");
    let bundle = rt.export_diagnostics_zip(&zip_out).unwrap();
    for h in &bundle.harnesses {
        if let Some(ref exe) = h.executable {
            assert!(exe.starts_with("<redacted>/"), "unsanitized exe: {exe}");
        }
    }
    let zip_bytes = fs::read(&zip_out).unwrap();
    assert_eq!(&zip_bytes[0..4], b"PK\x03\x04");

    // 3. P2-08: add_root rejects Hub data directory and its parent
    assert!(rt.add_root(paths.root()).is_err());
    assert!(rt.add_root(&base).is_err());

    // 4. P1-11: Pairing IPv4-mapped IPv6 rate limit normalization + unconsumed Approved slot returns PAIR_BUSY + reveal blocked
    let v4 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
    let v6_mapped = IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x0a00, 0x0005));
    for _ in 0..3 {
        rt.pairing.check_rate_limit(v4).unwrap();
    }
    for _ in 0..2 {
        rt.pairing.check_rate_limit(v6_mapped).unwrap();
    }
    assert!(rt.pairing.check_rate_limit(v4).is_err());

    let kp = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let csr = CertificateParams::new(Vec::<String>::new())
        .unwrap()
        .serialize_request(&kp)
        .unwrap()
        .pem()
        .unwrap();
    let nonce = [7u8; 32];
    let commit = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        Sha256::digest(nonce),
    );
    let phone_nonce =
        base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, nonce);
    let started = rt
        .pairing
        .start_discovery_pair(
            &rt.db,
            &rt.pki,
            true,
            PairStartRequest {
                name: "PhoneA".into(),
                kind: DeviceKind::Phone,
                csr: csr.clone(),
                commit: commit.clone(),
            },
        )
        .unwrap();
    rt.pairing
        .reveal_discovery_pair(
            &rt.pki,
            PairRevealRequest {
                pair_id: started.pair_id.clone(),
                phone_nonce: phone_nonce.clone(),
            },
        )
        .unwrap();
    rt.approve_pending_pair(&started.pair_id).unwrap();

    // Unconsumed Approved slot MUST return PAIR_BUSY on new start
    let busy_err = rt
        .pairing
        .start_discovery_pair(
            &rt.db,
            &rt.pki,
            true,
            PairStartRequest {
                name: "PhoneB".into(),
                kind: DeviceKind::Phone,
                csr: csr.clone(),
                commit,
            },
        )
        .unwrap_err();
    assert_eq!(busy_err.into_error_body().code, ErrorCode::PairBusy);

    // Reveal on already-Approved slot MUST fail
    assert!(
        rt.pairing
            .reveal_discovery_pair(
                &rt.pki,
                PairRevealRequest {
                    pair_id: started.pair_id.clone(),
                    phone_nonce,
                },
            )
            .is_err()
    );

    // 5. P2-01: Wrong device attempting complete_upload does NOT delete rightful owner's upload_id
    let payload = b"hello blob";
    let up = rt
        .blobs
        .begin_upload(
            "dev_owner",
            hub_proto::BlobBeginParams {
                name: "a.txt".into(),
                mime: "text/plain".into(),
                size: payload.len() as u64,
                sha256: sha256_hex(payload),
            },
        )
        .unwrap();
    let wrong_err = rt
        .blobs
        .complete_upload(&rt.db, "dev_attacker", &up.upload_id, payload)
        .unwrap_err();
    assert_eq!(wrong_err.into_error_body().code, ErrorCode::Forbidden);
    // Rightful owner can still complete the upload!
    let ok_blob = rt
        .blobs
        .complete_upload(&rt.db, "dev_owner", &up.upload_id, payload)
        .unwrap();
    assert_eq!(ok_blob.id, sha256_hex(payload));

    // 6. P2-06: Dangling symlink escaping root returns PATH_OUTSIDE_ROOT (not NOT_FOUND)
    #[cfg(unix)]
    {
        let root_dir = base.join("allowed_root");
        fs::create_dir_all(&root_dir).unwrap();
        let link = root_dir.join("escape_link");
        std::os::unix::fs::symlink("/etc/nonexistent_outside_file_xyz", &link).unwrap();
        let err = resolve_within_roots(std::slice::from_ref(&root_dir), &root_dir, "escape_link")
            .unwrap_err();
        assert_eq!(err.into_error_body().code, ErrorCode::PathOutsideRoot);
    }

    // 7. P3-03: Unborn HEAD reports staged files with `staged: true`
    let unborn = base.join("unborn_repo");
    fs::create_dir_all(&unborn).unwrap();
    Command::new("git")
        .args(["init", "-b", "main"])
        .current_dir(&unborn)
        .output()
        .unwrap();
    fs::write(unborn.join("staged.txt"), "line1\nline2\n").unwrap();
    Command::new("git")
        .args(["add", "staged.txt"])
        .current_dir(&unborn)
        .output()
        .unwrap();
    let gs = hub_core::git::collect_git_state(&unborn, &LoginEnv::from_current_process(), None)
        .await
        .unwrap();
    assert!(
        gs.files.iter().any(|f| f.path == "staged.txt" && f.staged),
        "staged file on unborn HEAD must be reported with staged=true: {:?}",
        gs.files
    );

    // 8. P3-01: PKI detects mismatched server cert/key on reload and regenerates
    let pki_dir = base.join("pki_mismatch");
    let pki_paths = HubPaths::from_root(pki_dir);
    pki_paths.ensure_and_validate().unwrap();
    let db_pki = hub_core::storage::Database::open(&pki_paths.db_file()).unwrap();
    let pki1 = PkiManager::load_or_init(&pki_paths, &db_pki).unwrap();
    let der1 = pki1.server_der();
    // Overwrite server.key with a mismatched key while keeping server.pem
    let unrelated_kp = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    write_private_file(
        &pki_paths.server_key(),
        unrelated_kp.serialize_pem().as_bytes(),
    )
    .unwrap();
    let pki2 = PkiManager::load_or_init(&pki_paths, &db_pki).unwrap();
    assert_ne!(
        pki2.server_der(),
        der1,
        "mismatched server cert/key must trigger clean regeneration"
    );

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}
