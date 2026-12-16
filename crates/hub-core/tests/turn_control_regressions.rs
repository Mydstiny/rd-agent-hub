//! Turn control regressions (workbench audit 2026-12-15, items A03, A04, A05, B09):
//! interrupt bound to the expected turn and honest about desktop sessions it cannot stop, queue
//! entries that survive failed hand-overs and Hub restarts, 「立即发送」 that keeps the whole input,
//! and queue entries that carry the client's operation id.

use async_trait::async_trait;
use hub_adapters::{
    AdapterError, AdapterEvent, AdapterResult, AppliedConfig, ApprovalDecision, ConfigPatch,
    EnvSnapshot, ExternalActivity, HarnessAdapter, HistoryPage, ItemRef, ListQuery, LiveSession,
    NativeSessionMeta, OneShotReq, OpenSpec, Page, PageReq, ProbeResult, QuestionAnswers,
    QueuedMessage, QuotaSnapshot, RewindOutcome, SendMode, SpectateHandle, TurnRef, UserInput,
};
use hub_core::paths::HubPaths;
use hub_core::pki::sha256_hex;
use hub_core::runtime::{HubRuntime, RequestContext, RuntimeTuning};
use hub_core::storage::{BlobRow, Database, DeviceRecord, now_ms};
use hub_proto::{
    Capabilities, ConnectionScope, DeviceKind, DeviceRole, ErrorBody, HarnessId, HarnessState,
    ItemPayload, MethodName, ModeInfo, NormMode, NoticeCode, QueueItemState, SessionConfig,
    SessionControl, SessionStatus, TurnStatus,
};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
struct Sent {
    text: String,
    attachments: usize,
    refs: Vec<String>,
    mode: SendMode,
}

#[derive(Clone, Copy)]
enum FailWith {
    Busy,
    Protocol,
}

#[derive(Default)]
struct Shared {
    sent: Mutex<Vec<Sent>>,
    fail_next: Mutex<Option<FailWith>>,
    sink: Mutex<Option<mpsc::UnboundedSender<AdapterEvent>>>,
    current_turn: Mutex<Option<String>>,
    turn_idx: AtomicU32,
    interrupts: AtomicU32,
    external: Mutex<Vec<ExternalActivity>>,
    open_busy_elsewhere: Mutex<bool>,
}

struct ScriptedAdapter {
    shared: Arc<Shared>,
    can_interrupt: bool,
}

struct ScriptedLive {
    native_id: String,
    shared: Arc<Shared>,
    config: SessionConfig,
}

fn test_caps(can_interrupt: bool) -> Capabilities {
    Capabilities {
        modes: vec![ModeInfo {
            id: "auto_edit".into(),
            norm: NormMode::AutoEdit,
            rank: 2,
            label_key: "mode.auto_edit".into(),
        }],
        steer: true,
        interrupt: can_interrupt,
        ..Capabilities::default()
    }
}

#[async_trait]
impl HarnessAdapter for ScriptedAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Codex
    }

    async fn probe(&self, _env: &hub_adapters::LoginEnv) -> ProbeResult {
        ProbeResult {
            id: HarnessId::Codex,
            installed: true,
            executable: Some(PathBuf::from("/fake/codex")),
            version: Some("0.171.0".into()),
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: test_caps(self.can_interrupt),
            models: Vec::new(),
        }
    }

    async fn list_sessions(&self, _q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        Ok(Page {
            items: Vec::new(),
            next: None,
        })
    }

    async fn read_history(&self, _native_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        Ok(HistoryPage {
            items: Vec::new(),
            more: false,
        })
    }

    async fn open(
        &self,
        spec: OpenSpec,
        sink: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<Box<dyn LiveSession>> {
        if *self.shared.open_busy_elsewhere.lock().unwrap() {
            return Err(AdapterError::SessionBusyElsewhere);
        }
        *self.shared.sink.lock().unwrap() = Some(sink);
        Ok(Box::new(ScriptedLive {
            native_id: spec
                .native_id
                .clone()
                .unwrap_or_else(|| format!("native_{}", ulid::Ulid::new())),
            shared: Arc::clone(&self.shared),
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode: "auto_edit".into(),
                norm: NormMode::AutoEdit,
                fast: spec.config.fast,
            },
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        Ok(self.shared.external.lock().unwrap().clone())
    }

    async fn spectate(
        &self,
        _native_id: &str,
        _sink: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<SpectateHandle> {
        Err(AdapterError::Unsupported("spectate".into()))
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        Err(AdapterError::Unsupported("quota".into()))
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<hub_proto::ModelInfo>> {
        Ok(Vec::new())
    }

    async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
        Ok(EnvSnapshot::default())
    }

    async fn set_archived(&self, _native_id: &str, _archived: bool) -> AdapterResult<()> {
        Ok(())
    }

    async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
        Err(AdapterError::Unsupported("oneshot".into()))
    }
}

impl Shared {
    fn emit(&self, ev: AdapterEvent) {
        if let Some(tx) = self.sink.lock().unwrap().as_ref() {
            let _ = tx.send(ev);
        }
    }

    /// Ends the running turn the way the engine reports it.
    fn finish_turn(&self, status: TurnStatus) {
        let Some(tid) = self.current_turn.lock().unwrap().take() else {
            return;
        };
        self.emit(AdapterEvent::TurnCompleted {
            turn_id: tid,
            status,
            ended_at: now_ms(),
        });
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl LiveSession for ScriptedLive {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, mode: SendMode) -> AdapterResult<TurnRef> {
        if let Some(fail) = self.shared.fail_next.lock().unwrap().take() {
            return Err(match fail {
                FailWith::Busy => AdapterError::SessionBusy,
                FailWith::Protocol => AdapterError::Protocol("engine refused the message".into()),
            });
        }
        self.shared.sent.lock().unwrap().push(Sent {
            text: input.text.clone(),
            attachments: input.attachment_paths.len(),
            refs: input.refs.clone(),
            mode,
        });
        if mode == SendMode::Steer {
            let tid = self.shared.current_turn.lock().unwrap().clone();
            return Ok(TurnRef {
                turn_id: tid.unwrap_or_default(),
            });
        }
        let idx = self.shared.turn_idx.fetch_add(1, Ordering::SeqCst) + 1;
        let tid = format!("turn_{idx}");
        *self.shared.current_turn.lock().unwrap() = Some(tid.clone());
        self.shared.emit(AdapterEvent::TurnStarted {
            turn_id: tid.clone(),
            index: idx,
            started_at: now_ms(),
        });
        Ok(TurnRef { turn_id: tid })
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        self.shared.interrupts.fetch_add(1, Ordering::SeqCst);
        self.shared.finish_turn(TurnStatus::Interrupted);
        Ok(())
    }

    async fn answer_approval(
        &mut self,
        _approval_id: &str,
        _decision: ApprovalDecision,
    ) -> AdapterResult<()> {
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
            config: self.config.clone(),
        })
    }

    async fn compact(&mut self) -> AdapterResult<()> {
        Ok(())
    }

    async fn rename(&mut self, _title: &str) -> AdapterResult<()> {
        Ok(())
    }

    async fn fork(&mut self, _at_item: Option<ItemRef>) -> AdapterResult<NativeSessionMeta> {
        Err(AdapterError::Unsupported("fork".into()))
    }

    async fn rewind_conversation(&mut self, _to_turn: &TurnRef) -> AdapterResult<RewindOutcome> {
        Ok(RewindOutcome::Unsupported)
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

    async fn close(self: Box<Self>) -> AdapterResult<()> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------

struct Fixture {
    rt: Arc<HubRuntime>,
    shared: Arc<Shared>,
    ctx: RequestContext,
    sid: String,
    root: PathBuf,
    data: PathBuf,
}

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rd-hub-turnctl-{label}-{}",
        ulid::Ulid::new().to_string().to_lowercase()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn fast_tuning() -> RuntimeTuning {
    RuntimeTuning {
        skip_login_env_capture: true,
        enable_maintenance_loop: false,
        ..RuntimeTuning::default()
    }
}

fn seed_device(rt: &HubRuntime, id: &str) -> DeviceRecord {
    let now = now_ms();
    let rec = DeviceRecord {
        id: id.to_string(),
        name: format!("Pad-{id}"),
        kind: DeviceKind::Tablet,
        fingerprint: sha256_hex(format!("fp-{id}").as_bytes()),
        expires_at: now + 3600 * 1000,
        next_fingerprint: None,
        next_expires_at: None,
        role: DeviceRole::Operator,
        cap: None,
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
        locale: "zh-CN".to_string(),
    }
}

async fn start_fixture(label: &str, can_interrupt: bool) -> Fixture {
    let tmp = make_temp_dir(label);
    let root = tmp.join("workspace");
    fs::create_dir_all(root.join("demo").join(".git")).unwrap();
    let shared = Arc::new(Shared::default());
    let data = tmp.join("hub-data");
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data),
        fast_tuning(),
        vec![Arc::new(ScriptedAdapter {
            shared: Arc::clone(&shared),
            can_interrupt,
        })],
    )
    .await
    .unwrap();
    rt.add_root(&root).unwrap();
    rt.set_global_cap(NormMode::Full).unwrap();
    let dev = seed_device(&rt, "dev_pad");
    let ctx = make_ctx(&dev);
    let created = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "codex", "root": root, "path": "demo", "title": "Turn control" }),
            Some(format!("op_create_{label}")),
        )
        .await
        .unwrap();
    let sid = created["sid"].as_str().unwrap().to_string();
    Fixture {
        rt,
        shared,
        ctx,
        sid,
        root,
        data,
    }
}

impl Fixture {
    async fn rpc(&self, method: MethodName, params: Value, op: &str) -> Result<Value, ErrorBody> {
        self.rt
            .dispatch_rpc(&self.ctx, method, params, Some(op.to_string()))
            .await
    }

    async fn send(&self, text: &str, when: &str, op: &str) -> Value {
        self.rpc(
            MethodName::TurnSend,
            json!({ "sid": self.sid, "input": { "text": text }, "when": when }),
            op,
        )
        .await
        .unwrap()
    }

    async fn queue_input(&self, input: Value, op: &str) -> String {
        let res = self
            .rpc(
                MethodName::TurnSend,
                json!({ "sid": self.sid, "input": input, "when": "queue", "clientOp": op }),
                op,
            )
            .await
            .unwrap();
        res["queued"].as_str().expect("queued id").to_string()
    }

    fn queue_ids(&self) -> Vec<String> {
        self.rt
            .db
            .list_queue(&self.sid)
            .unwrap()
            .into_iter()
            .map(|q| q.id)
            .collect()
    }

    fn add_blob(&self, id: &str) {
        self.rt
            .db
            .upsert_blob(&BlobRow {
                id: id.to_string(),
                mime: "image/png".into(),
                size: 4,
                name: Some("shot.png".into()),
                created_at: now_ms(),
                ref_count: 0,
                upload_state: "complete".into(),
            })
            .unwrap();
    }

    async fn wait_status(&self, expected: SessionStatus) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let row = self.rt.db.get_session(&self.sid).unwrap().unwrap();
            if row.summary.status == expected {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {expected:?}, now {:?}",
                row.summary.status
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_until<F: Fn(&Fixture) -> bool>(&self, what: &str, cond: F) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !cond(self) {
            assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Starts a turn and waits until the Hub reports it running.
    async fn start_running_turn(&self, op: &str) {
        self.send("first task", "now", op).await;
        self.wait_status(SessionStatus::Running).await;
        self.wait_until("current turn known", |f| {
            f.shared.current_turn.lock().unwrap().is_some()
        })
        .await;
    }
}

// --- A04 -------------------------------------------------------------------------------------

#[tokio::test]
async fn a04_unreadable_attachment_keeps_entry_in_place_and_holds_the_queue() {
    let f = start_fixture("a04-attach", true).await;
    f.start_running_turn("op_a04_first").await;
    let broken = f
        .queue_input(
            json!({ "text": "look at this", "attachments": ["blob_missing"] }),
            "op_a04_q1",
        )
        .await;
    let next = f
        .queue_input(json!({ "text": "then this" }), "op_a04_q2")
        .await;

    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_until("broken entry marked failed", |f| {
        f.rt.db.list_queue(&f.sid).unwrap()[0].state == QueueItemState::Failed
    })
    .await;
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(q.len(), 2, "nothing is dropped");
    assert_eq!(q[0].id, broken);
    assert_eq!(q[0].last_error.as_deref(), Some("NOT_FOUND"));
    assert_eq!(
        q[0].input.attachments.as_deref(),
        Some(&["blob_missing".to_string()][..]),
        "the original input stays queryable"
    );
    assert_eq!(q[1].id, next);
    assert_eq!(q[1].state, QueueItemState::Queued);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        f.shared.sent().len(),
        1,
        "the queue does not skip the failed head"
    );

    let bg =
        f.rt.dispatch_rpc(&f.ctx, MethodName::SessionBg, json!({ "sid": f.sid }), None)
            .await
            .unwrap();
    let meta = bg["bg"]["queueMeta"].as_array().unwrap();
    assert_eq!(meta[0]["state"], "failed");
    assert_eq!(meta[0]["error"], "NOT_FOUND");
    assert_eq!(meta[0]["attachments"], 1);
    assert_eq!(meta[1]["state"], "queued");

    // Removing the failed head lets the rest go out.
    f.rpc(
        MethodName::QueueRemove,
        json!({ "sid": f.sid, "id": broken }),
        "op_a04_rm",
    )
    .await
    .unwrap();
    f.wait_until("next entry dispatched", |f| f.shared.sent().len() == 2)
        .await;
    assert_eq!(f.shared.sent()[1].text, "then this");
    f.wait_until("queue empty", |f| f.queue_ids().is_empty())
        .await;
}

#[tokio::test]
async fn a04_engine_refusal_marks_failed_and_busy_goes_back_to_queued() {
    let f = start_fixture("a04-engine", true).await;
    f.start_running_turn("op_a04e_first").await;
    let q1 = f.queue_input(json!({ "text": "one" }), "op_a04e_q1").await;

    // Busy engine: the entry goes back as `queued`, without an error, and nothing ran.
    *f.shared.fail_next.lock().unwrap() = Some(FailWith::Busy);
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_status(SessionStatus::Idle).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].id, q1);
    assert_eq!(q[0].state, QueueItemState::Queued);
    assert_eq!(q[0].last_error, None);
    assert_eq!(f.shared.sent().len(), 1);

    // Refused by the engine: kept as `failed` with the reason.
    f.send("second task", "now", "op_a04e_second").await;
    f.wait_until("second turn", |f| f.shared.sent().len() == 2)
        .await;
    *f.shared.fail_next.lock().unwrap() = Some(FailWith::Protocol);
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_until("failed", |f| {
        f.rt.db.list_queue(&f.sid).unwrap()[0].state == QueueItemState::Failed
    })
    .await;
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(q[0].id, q1);
    assert_eq!(q[0].last_error.as_deref(), Some("HARNESS_PROTOCOL_ERROR"));
    assert_eq!(f.shared.sent().len(), 2);
}

#[tokio::test]
async fn a04_hub_restart_mid_dispatch_keeps_entry_as_unknown_and_never_resends() {
    let f = start_fixture("a04-restart", true).await;
    f.start_running_turn("op_a04r_first").await;
    let q1 = f
        .queue_input(json!({ "text": "maybe sent" }), "op_a04r_q1")
        .await;
    let q2 = f
        .queue_input(json!({ "text": "after it" }), "op_a04r_q2")
        .await;
    // The Hub claimed q1 and died before the engine answered.
    let claimed = f.rt.db.claim_next_queue(&f.sid).unwrap().unwrap();
    assert_eq!(claimed.id, q1);
    assert_eq!(
        f.rt.db
            .remove_queue_item(&f.sid, &q1)
            .unwrap_err()
            .into_error_body()
            .code,
        hub_proto::ErrorCode::SessionBusy,
        "an entry being handed over cannot be removed underneath"
    );
    let data = f.data.clone();
    let shared = Arc::clone(&f.shared);
    let sid = f.sid.clone();
    f.rt.shutdown().await;
    drop(f);

    // What the next daemon does on start (`HubRuntime::start_*` right after receipt recovery);
    // background tasks of the old runtime in this test process still hold its instance lock.
    let db = Database::open(&HubPaths::from_root(&data).db_file()).unwrap();
    assert_eq!(db.recover_inflight_queue().unwrap(), 1);
    let q = db.list_queue(&sid).unwrap();
    assert_eq!(q.len(), 2);
    assert_eq!(q[0].id, q1);
    assert_eq!(q[0].state, QueueItemState::Unknown);
    assert_eq!(q[0].last_error.as_deref(), Some("QUEUE_DISPATCH_UNKNOWN"));
    assert_eq!(q[0].input.text, "maybe sent");
    assert_eq!(q[1].id, q2);
    // At most once: the unknown head is never claimed automatically.
    assert!(db.claim_next_queue(&sid).unwrap().is_none());
    assert_eq!(shared.sent().len(), 1);
}

// --- A05 -------------------------------------------------------------------------------------

#[tokio::test]
async fn a05_promote_keeps_attachments_refs_comments_and_order() {
    let f = start_fixture("a05", true).await;
    f.add_blob("blob_a");
    f.start_running_turn("op_a05_first").await;
    // Same text, different extras; plus one after them.
    let qa = f
        .queue_input(
            json!({ "text": "same", "attachments": ["blob_a"] }),
            "op_a05_qa",
        )
        .await;
    let qb = f
        .queue_input(
            json!({
                "text": "same",
                "refs": ["src/lib.rs"],
                "comments": [{ "path": "src/lib.rs", "line": 3, "side": "new", "text": "rename this" }]
            }),
            "op_a05_qb",
        )
        .await;
    let qc = f.queue_input(json!({ "text": "after" }), "op_a05_qc").await;

    let res = f
        .rpc(
            MethodName::QueuePromote,
            json!({ "sid": f.sid, "id": qb }),
            "op_a05_promote_b",
        )
        .await
        .unwrap();
    assert!(res["turn"].is_string());
    let sent = f.shared.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].mode, SendMode::Steer);
    assert!(sent[1].text.starts_with("same"));
    assert!(sent[1].text.contains("rename this"), "comments go with it");
    assert_eq!(sent[1].refs, vec!["src/lib.rs".to_string()]);
    assert_eq!(
        sent[1].attachments, 0,
        "the other entry's attachment is not mixed in"
    );
    assert_eq!(f.queue_ids(), vec![qa.clone(), qc.clone()]);

    // Retrying the same operation after a reconnect returns the same answer and sends nothing.
    let again = f
        .rpc(
            MethodName::QueuePromote,
            json!({ "sid": f.sid, "id": qb }),
            "op_a05_promote_b",
        )
        .await
        .unwrap();
    assert_eq!(again, res);
    assert_eq!(f.shared.sent().len(), 2);

    // The engine refuses: the entry stays where it was, with its attachment.
    *f.shared.fail_next.lock().unwrap() = Some(FailWith::Protocol);
    let err = f
        .rpc(
            MethodName::QueuePromote,
            json!({ "sid": f.sid, "id": qa }),
            "op_a05_promote_a1",
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, hub_proto::ErrorCode::HarnessProtocolError);
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(f.queue_ids(), vec![qa.clone(), qc.clone()]);
    assert_eq!(q[0].state, QueueItemState::Queued);
    assert_eq!(
        q[0].input.attachments.as_deref(),
        Some(&["blob_a".to_string()][..])
    );

    // Second try goes through with the attachment.
    f.rpc(
        MethodName::QueuePromote,
        json!({ "sid": f.sid, "id": qa }),
        "op_a05_promote_a2",
    )
    .await
    .unwrap();
    let sent = f.shared.sent();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[2].attachments, 1);
    assert_eq!(f.queue_ids(), vec![qc.clone()]);

    // While idle, 「立即发送」 starts a new turn with it.
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_until("qc drains after the turn", |f| f.queue_ids().is_empty())
        .await;
    assert_eq!(f.shared.sent()[3].mode, SendMode::New);
    assert_eq!(f.shared.sent()[3].text, "after");
}

#[tokio::test]
async fn a05_promote_while_idle_starts_a_turn_and_unknown_entries_can_be_sent_explicitly() {
    let f = start_fixture("a05-idle", true).await;
    f.start_running_turn("op_a05i_first").await;
    let q1 = f
        .queue_input(json!({ "text": "check" }), "op_a05i_q1")
        .await;
    let _ = f.rt.db.claim_next_queue(&f.sid).unwrap();
    f.rt.db.recover_inflight_queue().unwrap();
    f.rpc(
        MethodName::TurnInterrupt,
        json!({ "sid": f.sid }),
        "op_a05i_stop",
    )
    .await
    .unwrap();
    f.wait_status(SessionStatus::Idle).await;
    assert_eq!(
        f.rt.db.list_queue(&f.sid).unwrap()[0].state,
        QueueItemState::Unknown
    );

    f.rpc(
        MethodName::QueuePromote,
        json!({ "sid": f.sid, "id": q1 }),
        "op_a05i_promote",
    )
    .await
    .unwrap();
    let sent = f.shared.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].mode, SendMode::New);
    assert_eq!(sent[1].text, "check");
    assert!(f.queue_ids().is_empty());
}

// --- A03 -------------------------------------------------------------------------------------

#[tokio::test]
async fn a03_interrupt_targets_the_expected_turn_only() {
    let f = start_fixture("a03", true).await;
    // Nothing running: nothing is sent to the engine.
    let res = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid, "turn": "turn_0" }),
            "op_a03_idle",
        )
        .await
        .unwrap();
    assert_eq!(res["state"], "ended");
    assert_eq!(f.shared.interrupts.load(Ordering::SeqCst), 0);

    f.start_running_turn("op_a03_first").await;
    // A stale target (the turn the user saw already ended, a newer one runs now) stops nothing.
    let res = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid, "turn": "turn_0" }),
            "op_a03_stale",
        )
        .await
        .unwrap();
    assert_eq!(res["state"], "ended");
    assert_eq!(f.shared.interrupts.load(Ordering::SeqCst), 0);
    assert_eq!(
        f.rt.db.get_session(&f.sid).unwrap().unwrap().summary.status,
        SessionStatus::Running
    );

    let res = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid, "turn": "turn_1" }),
            "op_a03_stop",
        )
        .await
        .unwrap();
    assert_eq!(res["state"], "requested");
    assert_eq!(res["turn"], "turn_1");
    assert_eq!(f.shared.interrupts.load(Ordering::SeqCst), 1);
    f.wait_status(SessionStatus::Idle).await;

    // Next turn runs; replaying the old stop (same op after a reconnect) must not stop it.
    f.send("second task", "now", "op_a03_second").await;
    f.wait_status(SessionStatus::Running).await;
    let replay = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid, "turn": "turn_1" }),
            "op_a03_stop",
        )
        .await
        .unwrap();
    assert_eq!(
        replay["state"], "requested",
        "receipt replay, not a new stop"
    );
    let fresh = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid, "turn": "turn_1" }),
            "op_a03_stop_again",
        )
        .await
        .unwrap();
    assert_eq!(fresh["state"], "ended");
    assert_eq!(f.shared.interrupts.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.rt.db.get_session(&f.sid).unwrap().unwrap().summary.status,
        SessionStatus::Running
    );
}

#[tokio::test]
async fn a03_engine_without_interrupt_is_refused_with_origin_hint() {
    let f = start_fixture("a03-nocap", false).await;
    f.start_running_turn("op_a03n_first").await;
    let err = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid }),
            "op_a03n_stop",
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, hub_proto::ErrorCode::CapabilityUnavailable);
    assert_eq!(err.data.as_ref().unwrap()["hint"], "origin");
    assert_eq!(f.shared.interrupts.load(Ordering::SeqCst), 0);
    assert_eq!(
        f.rt.db.get_session(&f.sid).unwrap().unwrap().summary.status,
        SessionStatus::Running
    );
}

async fn make_external(f: &Fixture, pid: Option<u32>) -> String {
    f.rpc(
        MethodName::SessionRelease,
        json!({ "sid": f.sid }),
        "op_release",
    )
    .await
    .unwrap();
    let native_id = f.rt.db.get_session(&f.sid).unwrap().unwrap().native_id;
    *f.shared.external.lock().unwrap() = vec![ExternalActivity {
        native_id: native_id.clone(),
        pid,
        busy: true,
    }];
    f.rt.poll_external_activity().await.unwrap();
    let row = f.rt.db.get_session(&f.sid).unwrap().unwrap();
    assert_eq!(row.summary.control, SessionControl::External);
    assert_eq!(row.summary.status, SessionStatus::Running);
    native_id
}

fn interrupted_notices(f: &Fixture) -> usize {
    f.rt.db
        .list_all_items(&f.sid)
        .unwrap()
        .iter()
        .filter(|it| {
            matches!(
                it.payload,
                ItemPayload::Notice {
                    code: NoticeCode::Interrupted,
                    ..
                }
            )
        })
        .count()
}

#[tokio::test]
async fn a03_desktop_session_without_exact_process_is_not_reported_stopped() {
    let f = start_fixture("a03-ext", true).await;
    make_external(&f, None).await;
    let err = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid }),
            "op_a03e_stop",
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, hub_proto::ErrorCode::CapabilityUnavailable);
    let data = err.data.unwrap();
    assert_eq!(data["reason"], "external_process_unknown");
    assert_eq!(data["hint"], "origin");
    let row = f.rt.db.get_session(&f.sid).unwrap().unwrap();
    assert_eq!(row.summary.control, SessionControl::External);
    assert_eq!(row.summary.status, SessionStatus::Running);
    assert_eq!(
        interrupted_notices(&f),
        0,
        "no 已中断 notice for a stop that never happened"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a03_desktop_session_stop_waits_for_the_engine() {
    let f = start_fixture("a03-ext-pid", true).await;
    let mut child = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    make_external(&f, Some(child.id())).await;
    let res = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid }),
            "op_a03p_stop",
        )
        .await
        .unwrap();
    assert_eq!(res["state"], "requested");
    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    assert!(!status.success(), "the desktop process got SIGINT");
    // Still external until the engine's own activity says it stopped.
    let row = f.rt.db.get_session(&f.sid).unwrap().unwrap();
    assert_eq!(row.summary.control, SessionControl::External);
    assert_eq!(interrupted_notices(&f), 0);
    f.shared.external.lock().unwrap().clear();
    f.rt.poll_external_activity().await.unwrap();
    let row = f.rt.db.get_session(&f.sid).unwrap().unwrap();
    assert_eq!(row.summary.control, SessionControl::Resumable);
    assert_eq!(row.summary.status, SessionStatus::Idle);
}

// --- B09 -------------------------------------------------------------------------------------

#[tokio::test]
async fn b09_queue_entries_carry_the_client_operation_id() {
    let f = start_fixture("b09", true).await;
    f.add_blob("blob_b");
    f.start_running_turn("op_b09_first").await;
    let q1 = f
        .queue_input(
            json!({ "text": "same", "attachments": ["blob_b"] }),
            "op_b09_q1",
        )
        .await;
    let q2 = f.queue_input(json!({ "text": "same" }), "op_b09_q2").await;
    let bg =
        f.rt.dispatch_rpc(&f.ctx, MethodName::SessionBg, json!({ "sid": f.sid }), None)
            .await
            .unwrap();
    let meta = bg["bg"]["queueMeta"].as_array().unwrap();
    assert_eq!(meta.len(), 2);
    assert_eq!(meta[0]["id"], q1.as_str());
    assert_eq!(meta[0]["op"], "op_b09_q1");
    assert_eq!(meta[0]["attachments"], 1);
    assert_eq!(meta[1]["id"], q2.as_str());
    assert_eq!(meta[1]["op"], "op_b09_q2");
    assert_eq!(meta[1]["attachments"], 0);
}

#[tokio::test]
async fn b09_direct_send_downgraded_to_queue_reports_queued_with_its_op() {
    let f = start_fixture("b09-ext", true).await;
    make_external(&f, None).await;
    *f.shared.open_busy_elsewhere.lock().unwrap() = true;
    let res = f
        .rpc(
            MethodName::TurnSend,
            json!({ "sid": f.sid, "input": { "text": "do it now" }, "when": "now", "clientOp": "op_b09_now" }),
            "op_b09_now",
        )
        .await
        .unwrap();
    let qid = res["queued"].as_str().expect("downgraded to the Hub queue");
    assert!(res.get("turn").is_none());
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].id, qid);
    assert_eq!(q[0].client_op.as_deref(), Some("op_b09_now"));
    let _ = &f.root;
}

#[test]
fn a04_queue_columns_are_added_to_an_existing_database() {
    let tmp = make_temp_dir("a04-migrate");
    let paths = HubPaths::from_root(tmp.join("hub-data"));
    paths.ensure_and_validate().unwrap();
    let path = paths.db_file();
    drop(Database::open(&path).unwrap());
    // Shape of a queue table written by a Hub before this change, with one waiting row.
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = OFF;
             ALTER TABLE queue DROP COLUMN state;
             ALTER TABLE queue DROP COLUMN client_op;
             ALTER TABLE queue DROP COLUMN last_error;
             ALTER TABLE queue DROP COLUMN dispatch_started_at;
             INSERT INTO queue (id, sid, device_id, input_json, created_at)
             VALUES ('q_old', 's_old', 'd', '{\"text\":\"legacy\"}', 1);",
        )
        .unwrap();
    }
    let db = Database::open(&path).unwrap();
    let q = db.list_queue("s_old").unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(q[0].state, QueueItemState::Queued);
    assert_eq!(q[0].client_op, None);
    assert_eq!(q[0].input.text, "legacy");
}
