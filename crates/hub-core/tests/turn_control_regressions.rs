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
use hub_core::runtime::{
    ConnectionHandle, HubRuntime, OutboundMsg, OutboundQueue, RequestContext, RuntimeTuning,
};
use hub_core::storage::{BlobRow, Database, DeviceRecord, now_ms};
use hub_proto::{
    ApprovalKind, ApprovalOption, ApprovalState, Capabilities, ConnectionScope, DeviceKind,
    DeviceRole, ErrorBody, ErrorCode, EventKind, HarnessErrorCode, HarnessId, HarnessState, Item,
    ItemPayload, ItemStatus, MethodName, ModeInfo, NormMode, NoticeCode, NoticeLevel,
    QuestionState, QueueItemState, SessionConfig, SessionControl, SessionOrigin, SessionStatus,
    Turn, TurnStatus, UserVia,
};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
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
    open_fails: AtomicU32,
    opens: AtomicU32,
    closes: AtomicU32,
    history: Mutex<Vec<Item>>,
    /// What spectating replays when it starts.
    replay: Mutex<Vec<Item>>,
    spectate_sink: Mutex<Option<mpsc::UnboundedSender<AdapterEvent>>>,
    probes: AtomicU32,
    signed_out: AtomicBool,
    slow_probe: AtomicBool,
}

struct ScriptedAdapter {
    shared: Arc<Shared>,
    can_interrupt: bool,
    id: HarnessId,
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
        spectate: true,
        interrupt: can_interrupt,
        ..Capabilities::default()
    }
}

#[async_trait]
impl HarnessAdapter for ScriptedAdapter {
    fn id(&self) -> HarnessId {
        self.id
    }

    async fn probe(&self, _env: &hub_adapters::LoginEnv) -> ProbeResult {
        self.shared.probes.fetch_add(1, Ordering::SeqCst);
        if self.shared.slow_probe.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        let signed_out = self.shared.signed_out.load(Ordering::SeqCst);
        ProbeResult {
            id: self.id,
            installed: true,
            executable: Some(PathBuf::from("/fake/codex")),
            version: Some("0.171.0".into()),
            untested: false,
            state: if signed_out {
                HarnessState::Error
            } else {
                HarnessState::Ready
            },
            error: signed_out.then_some(HarnessErrorCode::HarnessNotLoggedIn),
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
            items: self.shared.history.lock().unwrap().clone(),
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
        self.shared.opens.fetch_add(1, Ordering::SeqCst);
        let failing = self.shared.open_fails.load(Ordering::SeqCst);
        if failing > 0 {
            self.shared.open_fails.store(failing - 1, Ordering::SeqCst);
            return Err(AdapterError::SpawnFailed("no process today".into()));
        }
        *self.shared.sink.lock().unwrap() = Some(sink);
        Ok(Box::new(ScriptedLive {
            native_id: spec
                .native_id
                .clone()
                .filter(|_| !spec.fork)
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
        sink: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<SpectateHandle> {
        for item in self.shared.replay.lock().unwrap().iter() {
            let _ = sink.send(AdapterEvent::ItemCompleted { item: item.clone() });
        }
        *self.shared.spectate_sink.lock().unwrap() = Some(sink);
        Ok(SpectateHandle::new(tokio::sync::oneshot::channel().0))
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
        self.shared.closes.fetch_add(1, Ordering::SeqCst);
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
    start_fixture_with(label, can_interrupt, HarnessId::Codex, fast_tuning()).await
}

async fn start_fixture_with(
    label: &str,
    can_interrupt: bool,
    id: HarnessId,
    tuning: RuntimeTuning,
) -> Fixture {
    let tmp = make_temp_dir(label);
    let root = tmp.join("workspace");
    fs::create_dir_all(root.join("demo").join(".git")).unwrap();
    let shared = Arc::new(Shared::default());
    let data = tmp.join("hub-data");
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(&data),
        tuning,
        vec![Arc::new(ScriptedAdapter {
            shared: Arc::clone(&shared),
            can_interrupt,
            id,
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
            json!({ "harness": id, "root": root, "path": "demo", "title": "Turn control" }),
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

    /// For what the maintenance loop does: it first looks at the real engines of this computer.
    async fn wait_long<F: Fn(&Fixture) -> bool>(&self, what: &str, cond: F) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        while !cond(self) {
            assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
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

// --- Hub audit 2026-12-25 ---------------------------------------------------------------------

fn item(id: &str, turn: &str, seq: u64, ts: i64, payload: ItemPayload) -> Item {
    Item {
        id: id.into(),
        turn: turn.into(),
        seq,
        ts,
        status: ItemStatus::Done,
        agent: None,
        payload,
    }
}

fn user_item(id: &str, turn: &str, seq: u64, ts: i64, text: &str) -> Item {
    item(
        id,
        turn,
        seq,
        ts,
        ItemPayload::User {
            text: text.into(),
            attachments: Vec::new(),
            refs: Vec::new(),
            via: UserVia::Desktop,
            device: None,
        },
    )
}

fn reply(id: &str, turn: &str, seq: u64, ts: i64, text: &str) -> Item {
    item(
        id,
        turn,
        seq,
        ts,
        ItemPayload::Assistant { text: text.into() },
    )
}

impl Fixture {
    fn row(&self) -> hub_proto::SessionSummary {
        self.rt.db.get_session(&self.sid).unwrap().unwrap().summary
    }

    fn items(&self) -> Vec<Item> {
        self.rt.db.list_all_items(&self.sid).unwrap()
    }

    fn turn_id(&self) -> String {
        self.shared.current_turn.lock().unwrap().clone().unwrap()
    }

    fn harness_errors(&self) -> Vec<(String, Value)> {
        self.items()
            .into_iter()
            .filter_map(|it| match it.payload {
                ItemPayload::Notice {
                    code: NoticeCode::HarnessError,
                    data,
                    ..
                } => Some((it.turn, data.unwrap_or_default())),
                _ => None,
            })
            .collect()
    }

    async fn read(&self) -> Vec<String> {
        let page = self
            .rt
            .dispatch_rpc(
                &self.ctx,
                MethodName::SessionRead,
                json!({ "sid": self.sid }),
                None,
            )
            .await
            .unwrap();
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|it| it["kind"] != "notice")
            .map(|it| it["text"].as_str().unwrap_or("?").to_string())
            .collect()
    }

    /// A client that watches the session; returns its frame queue.
    fn watch(&self) -> Arc<OutboundQueue> {
        let outbound = Arc::new(OutboundQueue::new(1024));
        self.rt.register_connection(Arc::new(ConnectionHandle {
            conn_id: self.ctx.conn_id.clone(),
            device_id: self.ctx.device.id.clone(),
            peer_fingerprint: self.ctx.device.fingerprint.clone(),
            scope: ConnectionScope::Full,
            outbound: Arc::clone(&outbound),
            cancel_tx: tokio::sync::watch::channel(false).0,
            watched: Default::default(),
        }));
        self.rt
            .set_watched_sids(
                &self.ctx.device.id,
                ConnectionScope::Full,
                &self.ctx.conn_id,
                vec![self.sid.clone()],
            )
            .unwrap();
        outbound
    }
}

/// Everything queued for a client until it is quiet for a moment.
async fn frames(outbound: &OutboundQueue) -> Vec<Value> {
    let mut out = Vec::new();
    while let Ok(Some(OutboundMsg::Frame { text, .. })) =
        tokio::time::timeout(Duration::from_millis(300), outbound.pop()).await
    {
        out.push(serde_json::from_str(&text).unwrap());
    }
    out
}

#[tokio::test]
async fn h01_taking_over_a_running_desktop_session_leaves_it_usable() {
    let f = start_fixture("h01", true).await;
    make_external(&f, None).await;
    let created_before = f.row().created_at;

    // A fork is a session of its own, whatever its source is doing.
    let forked = f
        .rpc(
            MethodName::SessionTake,
            json!({ "sid": f.sid, "fork": true }),
            "op_h01_fork",
        )
        .await
        .unwrap();
    let fork =
        f.rt.db
            .get_session(forked["sid"].as_str().unwrap())
            .unwrap()
            .unwrap()
            .summary;
    assert_eq!(fork.status, SessionStatus::Idle);
    assert_eq!(fork.control, SessionControl::Managed);
    assert_eq!(fork.origin, SessionOrigin::Hub);
    assert!(fork.created_at > created_before);
    assert_eq!(fork.queued, 0);

    f.send("go", "now", "op_h01_1").await;
    f.shared.external.lock().unwrap().clear();
    f.rt.poll_external_activity().await.unwrap();
    f.wait_status(SessionStatus::Running).await;
    assert_eq!(f.row().control, SessionControl::Managed);
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_status(SessionStatus::Idle).await;
    f.send("again", "now", "op_h01_2").await;
    f.wait_status(SessionStatus::Running).await;
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_status(SessionStatus::Idle).await;
    f.rpc(
        MethodName::SessionRelease,
        json!({ "sid": f.sid }),
        "op_h01_3",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn h02_engine_exit_closes_the_engine_and_only_fails_a_running_turn() {
    let f = start_fixture("h02", true).await;
    f.shared.emit(AdapterEvent::Exited {
        reason: Some("bye".into()),
    });
    f.wait_until("released", |f| f.row().control == SessionControl::Resumable)
        .await;
    assert_eq!(f.row().status, SessionStatus::Idle);
    assert_eq!(f.shared.closes.load(Ordering::SeqCst), 1);
    assert!(f.harness_errors().is_empty());

    // The next message opens it again; this time the engine dies in the middle of the answer.
    f.start_running_turn("op_h02_1").await;
    let turn = f.turn_id();
    let mut streaming = reply("it_stream", &turn, 1, now_ms(), "");
    streaming.status = ItemStatus::Running;
    f.shared.emit(AdapterEvent::ItemStarted { item: streaming });
    f.shared.emit(AdapterEvent::ItemDelta {
        id: "it_stream".into(),
        off: 0,
        text: "half an ans".into(),
    });
    f.queue_input(json!({ "text": "next" }), "op_h02_q").await;
    f.shared.emit(AdapterEvent::Exited {
        reason: Some("signal 9".into()),
    });
    f.wait_status(SessionStatus::Error).await;
    assert_eq!(f.shared.closes.load(Ordering::SeqCst), 2);
    let turns = f.rt.db.list_turns(&f.sid).unwrap();
    assert_eq!(turns.last().unwrap().status, TurnStatus::Failed);
    let errors = f.harness_errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].0, turn);
    assert_eq!(errors[0].1["code"], "HARNESS_CRASHED");
    assert_eq!(errors[0].1["message"], "signal 9");
    let open = f.rt.db.get_item("it_stream").unwrap().unwrap();
    assert_eq!(open.status, ItemStatus::Cancelled);
    assert!(matches!(open.payload, ItemPayload::Assistant { text } if text == "half an ans"));
    // The message behind the failed turn says that it waits ...
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(q[0].state, QueueItemState::Failed);
    assert_eq!(q[0].last_error.as_deref(), Some("PREVIOUS_TURN_FAILED"));

    // ... and goes out after the next turn that works.
    f.start_running_turn("op_h02_2").await;
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_until("queue sent", |f| f.queue_ids().is_empty())
        .await;
    assert_eq!(f.shared.sent().last().unwrap().text, "next");

    // An adapter that explained the failure itself is not repeated.
    let turn = f.turn_id();
    f.shared.emit(AdapterEvent::Notice {
        turn_id: turn.clone(),
        level: NoticeLevel::Error,
        code: NoticeCode::HarnessError,
        data: Some(json!({ "code": "HARNESS_PROTOCOL_ERROR", "message": "why" })),
    });
    f.shared.emit(AdapterEvent::Exited { reason: None });
    f.wait_status(SessionStatus::Error).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let errors = f.harness_errors();
    assert_eq!(errors.iter().filter(|(t, _)| *t == turn).count(), 1);
}

#[tokio::test]
async fn h02_turn_failed_just_before_the_exit_still_says_why() {
    let f = start_fixture("h02b", true).await;
    f.start_running_turn("op_h02b").await;
    let turn = f.turn_id();
    f.shared.finish_turn(TurnStatus::Failed);
    f.shared.emit(AdapterEvent::Exited {
        reason: Some("exit status 1".into()),
    });
    f.wait_until("released", |f| f.row().control == SessionControl::Resumable)
        .await;
    assert_eq!(f.row().status, SessionStatus::Error);
    f.wait_until("explained", |f| f.harness_errors().len() == 1)
        .await;
    assert_eq!(f.harness_errors()[0].0, turn);
}

#[tokio::test]
async fn h04_desktop_work_after_a_hub_turn_is_shown_once() {
    let f = start_fixture("h04", true).await;
    f.start_running_turn("op_h04").await;
    let turn = f.turn_id();
    let t = now_ms();
    let own = user_item("it_u", &turn, 1, t, "first task");
    let answer = reply("it_a", &turn, 2, t, "Hub  answer");
    f.shared.emit(AdapterEvent::ItemCompleted { item: own });
    f.shared.emit(AdapterEvent::ItemCompleted { item: answer });
    f.shared.finish_turn(TurnStatus::Completed);
    f.wait_status(SessionStatus::Idle).await;
    let end = f.rt.db.list_turns(&f.sid).unwrap()[0].ended_at.unwrap();
    f.rpc(
        MethodName::SessionRelease,
        json!({ "sid": f.sid }),
        "op_h04_rel",
    )
    .await
    .unwrap();

    let mut history = vec![
        user_item("cld_0", "turn_1", 1, t - 3_600_000, "before the Hub"),
        user_item("cld_1", "turn_2", 2, t, "first task"),
        reply("cld_2", "turn_2", 3, t, "Hub answer"),
        user_item("cld_3", "turn_3", 4, end + 60_000, "on the computer"),
        reply("cld_4", "turn_3", 5, end + 61_000, "done there"),
    ];
    *f.shared.history.lock().unwrap() = history.clone();
    let expected = [
        "before the Hub",
        "first task",
        "Hub  answer",
        "on the computer",
        "done there",
    ];
    assert_eq!(f.read().await, expected);
    assert_eq!(f.read().await, expected);

    // The desktop goes on while a client watches: the replay adds nothing, the new item does.
    let outbound = f.watch();
    *f.shared.replay.lock().unwrap() = history.clone();
    let native_id = f.rt.db.get_session(&f.sid).unwrap().unwrap().native_id;
    *f.shared.external.lock().unwrap() = vec![ExternalActivity {
        native_id,
        pid: None,
        busy: true,
    }];
    f.rt.poll_external_activity().await.unwrap();
    let seen = frames(&outbound).await;
    assert!(
        seen.iter()
            .all(|e| e["k"] != "item.completed" || e["d"]["item"]["kind"] == "notice"),
        "{seen:?}"
    );
    history.push(user_item("cld_5", "turn_4", 6, end + 90_000, "one more"));
    let sink = f.shared.spectate_sink.lock().unwrap().clone().unwrap();
    sink.send(AdapterEvent::ItemCompleted {
        item: history[5].clone(),
    })
    .unwrap();
    let seen = frames(&outbound).await;
    assert_eq!(
        seen.iter().filter(|e| e["k"] == "item.completed").count(),
        1
    );
    *f.shared.history.lock().unwrap() = history.clone();
    assert_eq!(f.read().await.len(), expected.len() + 1);

    // Taking it over ends spectating, also after the desktop is done: nothing is shown twice.
    f.shared.external.lock().unwrap().clear();
    f.rt.poll_external_activity().await.unwrap();
    f.start_running_turn("op_h04_2").await;
    let _ = sink.send(AdapterEvent::ItemCompleted {
        item: user_item("cld_6", "turn_5", 7, now_ms(), "first task"),
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(f.rt.db.get_item("cld_6").unwrap().is_none());
}

#[tokio::test]
async fn h04_replaying_a_long_transcript_does_not_flood_the_client() {
    let f = start_fixture("h04-burst", true).await;
    make_external(&f, None).await;
    let outbound = f.watch();
    // The history cannot be read, so all of it is new to the cache.
    *f.shared.replay.lock().unwrap() = (0..3000u64)
        .map(|i| reply(&format!("cld_{i}"), "turn_1", i, 1_000 + i as i64, "x"))
        .collect();
    f.rt.poll_external_activity().await.unwrap();
    f.wait_until("replay stored", |f| f.items().len() >= 3000)
        .await;
    let seen = frames(&outbound).await;
    assert!(seen.len() < 200, "{} frames", seen.len());
    assert!(
        seen.iter()
            .any(|e| e["k"] == "sync.reset" && e["sid"] == f.sid.as_str())
    );
}

#[tokio::test]
async fn h08_attached_files_reach_the_engine_and_the_message_stays_as_written() {
    let f = start_fixture("h08", true).await;
    f.rpc(
        MethodName::TurnSend,
        json!({
            "sid": f.sid,
            "input": { "text": "look at @README.md", "refs": ["README.md", "src/main.rs", "a b.txt", "bad\nname"] },
            "when": "now"
        }),
        "op_h08",
    )
    .await
    .unwrap();
    let sent = f.shared.sent()[0].text.clone();
    assert_eq!(sent, "look at @README.md\n\n@src/main.rs\n@\"a b.txt\"");
    // The engine echoes the message it got.
    let echo = user_item("it_echo", &f.turn_id(), 1, now_ms(), &sent);
    f.shared
        .emit(AdapterEvent::ItemStarted { item: echo.clone() });
    f.shared.emit(AdapterEvent::ItemCompleted { item: echo });
    f.wait_until("echoed", |f| f.rt.db.get_item("it_echo").unwrap().is_some())
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    match f.rt.db.get_item("it_echo").unwrap().unwrap().payload {
        ItemPayload::User { text, refs, .. } => {
            assert_eq!(text, "look at @README.md");
            assert_eq!(refs.len(), 4);
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_unnamed_session_is_named_after_its_first_message() {
    let f = start_fixture("untitled", true).await;
    let created = f
        .rpc(
            MethodName::SessionCreate,
            json!({ "harness": HarnessId::Codex, "root": f.root, "path": "demo" }),
            "op_untitled_new",
        )
        .await
        .unwrap();
    let sid = created["sid"].as_str().unwrap().to_string();
    let title = |f: &Fixture| f.rt.db.get_session(&sid).unwrap().unwrap().summary.title;
    assert_eq!(title(&f), "");
    f.rpc(
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "\n  fix the login page  \nplease" }, "when": "now" }),
        "op_untitled_send",
    )
    .await
    .unwrap();
    f.wait_until("named", |f| title(f) == "fix the login page")
        .await;
}

#[tokio::test]
async fn h09_requests_of_a_finished_turn_are_cancelled() {
    let f = start_fixture("h09", true).await;
    f.start_running_turn("op_h09").await;
    let outbound = f.watch();
    f.shared.emit(AdapterEvent::ApprovalRequested {
        item_id: "it_apr".into(),
        turn_id: f.turn_id(),
        approval_id: "apr".into(),
        akind: ApprovalKind::Command,
        title: "t".into(),
        body: "b".into(),
        preview: None,
        options: vec![ApprovalOption::Allow],
    });
    f.shared.emit(AdapterEvent::QuestionAsked {
        item_id: "it_q".into(),
        turn_id: f.turn_id(),
        question_id: "q".into(),
        questions: Vec::new(),
    });
    f.wait_until("both pending", |f| f.row().pending.questions == 1)
        .await;
    f.rpc(
        MethodName::TurnInterrupt,
        json!({ "sid": f.sid }),
        "op_h09_stop",
    )
    .await
    .unwrap();
    f.wait_status(SessionStatus::Idle).await;
    assert_eq!(f.row().pending, Default::default());
    f.wait_until("cards closed", |f| {
        matches!(
            f.rt.db.get_item("it_q").unwrap().unwrap().payload,
            ItemPayload::Question {
                state: QuestionState::Cancelled,
                ..
            }
        )
    })
    .await;
    assert!(matches!(
        f.rt.db.get_item("it_apr").unwrap().unwrap().payload,
        ItemPayload::Approval {
            state: ApprovalState::Cancelled,
            ..
        }
    ));
    let resolved = frames(&outbound)
        .await
        .into_iter()
        .filter(|e| e["k"] == "approval.resolved" && e["d"]["state"] == "cancelled")
        .count();
    assert_eq!(resolved, 2);
}

#[tokio::test]
async fn h10_turns_are_numbered_by_the_hub_across_reopens() {
    let f = start_fixture("h10", true).await;
    for round in 0..3 {
        // What an adapter does after its process was started again.
        f.shared.turn_idx.store(0, Ordering::SeqCst);
        f.shared.emit(AdapterEvent::TurnStarted {
            turn_id: format!("t_{round}"),
            index: 1,
            started_at: now_ms(),
        });
        f.shared.emit(AdapterEvent::TurnCompleted {
            turn_id: format!("t_{round}"),
            status: TurnStatus::Completed,
            ended_at: now_ms(),
        });
    }
    f.wait_until("three turns", |f| {
        let t = f.rt.db.list_turns(&f.sid).unwrap();
        t.len() == 3 && t[2].status == TurnStatus::Completed
    })
    .await;
    let turns = f.rt.db.list_turns(&f.sid).unwrap();
    assert_eq!(turns.iter().map(|t| t.index).collect::<Vec<_>>(), [1, 2, 3]);
    // A steered message gets a turn of its own while the first one is open: that one ends with it.
    for id in ["t_a", "t_b"] {
        f.shared.emit(AdapterEvent::TurnStarted {
            turn_id: id.into(),
            index: 1,
            started_at: now_ms(),
        });
    }
    f.wait_until("both known", |f| {
        f.rt.db.list_turns(&f.sid).unwrap().len() == 5
    })
    .await;
    let turns = f.rt.db.list_turns(&f.sid).unwrap();
    assert_eq!(turns[3].status, TurnStatus::Completed);
    assert_eq!(turns[4].status, TurnStatus::Running);
}

#[tokio::test]
async fn h10_rewinding_data_with_repeated_indexes_keeps_older_turns() {
    let f = start_fixture("h10-old", true).await;
    let db = &f.rt.db;
    // As written by earlier Hubs: the numbering starts over with every process.
    for (i, (id, index)) in [("a", 1), ("b", 2), ("c", 1), ("d", 2)].iter().enumerate() {
        let at = 1_000 * (i as i64 + 1);
        db.upsert_turn(
            &f.sid,
            &Turn {
                id: id.to_string(),
                index: *index,
                started_at: at,
                ended_at: Some(at + 1),
                status: TurnStatus::Completed,
                checkpoint: None,
            },
        )
        .unwrap();
        db.upsert_item(
            &f.sid,
            &reply(&format!("it_{id}"), id, i as u64 + 1, at, id),
        )
        .unwrap();
    }
    db.upsert_item(&f.sid, &reply("desk", "turn_9", 5, 5_000, "desktop"))
        .unwrap();
    let turns = db.list_turns(&f.sid).unwrap();
    assert_eq!(
        turns
            .iter()
            .map(|t| (t.id.as_str(), t.index))
            .collect::<Vec<_>>(),
        [("a", 1), ("b", 2), ("c", 3), ("d", 4)]
    );
    db.delete_turns_and_items_from(&f.sid, "c").unwrap();
    assert_eq!(
        db.list_turns(&f.sid)
            .unwrap()
            .into_iter()
            .map(|t| t.id)
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(
        f.items().into_iter().map(|i| i.id).collect::<Vec<_>>(),
        ["it_a", "it_b"]
    );
}

#[tokio::test]
async fn h11_archiving_a_running_session_leaves_nothing_running() {
    let f = start_fixture("h11", true).await;
    f.start_running_turn("op_h11").await;
    f.rpc(
        MethodName::SessionArchive,
        json!({ "sid": f.sid }),
        "op_h11_a",
    )
    .await
    .unwrap();
    // The end of the stopped turn is still being processed; it must not bring the session back.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let row = f.rt.db.get_session(&f.sid).unwrap().unwrap();
    assert!(row.archived);
    assert_eq!(row.summary.control, SessionControl::Archived);
    assert_eq!(row.summary.status, SessionStatus::Idle);
    f.rpc(
        MethodName::SessionUnarchive,
        json!({ "sid": f.sid }),
        "op_h11_u",
    )
    .await
    .unwrap();
    assert_eq!(f.row().control, SessionControl::Resumable);
    f.send("go", "now", "op_h11_s").await;
    assert_eq!(f.shared.sent().len(), 2);
}

#[tokio::test]
async fn h12_message_for_a_busy_desktop_is_retried_until_it_is_handed_over() {
    let f = start_fixture("h12", true).await;
    make_external(&f, None).await;
    f.queue_input(json!({ "text": "later" }), "op_h12").await;
    f.shared.external.lock().unwrap().clear();
    let opens = f.shared.opens.load(Ordering::SeqCst);
    f.shared.open_fails.store(1, Ordering::SeqCst);
    f.rt.poll_external_activity().await.unwrap();
    f.wait_until("first try", |f| {
        f.shared.opens.load(Ordering::SeqCst) == opens + 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(f.queue_ids().len(), 1);
    assert_eq!(f.rt.db.desktop_drain_pending().unwrap().len(), 1);
    f.rt.poll_external_activity().await.unwrap();
    f.wait_until("sent", |f| f.shared.sent().len() == 1).await;
    f.wait_until("nothing waits any more", |f| {
        f.queue_ids().is_empty() && f.rt.db.desktop_drain_pending().unwrap().is_empty()
    })
    .await;
}

#[tokio::test]
async fn h12_queue_for_the_desktop_runs_without_any_client() {
    let mut tuning = fast_tuning();
    tuning.enable_maintenance_loop = true;
    let f = start_fixture_with("h12-alone", true, HarnessId::Codex, tuning).await;
    make_external(&f, None).await;
    f.queue_input(json!({ "text": "later" }), "op_h12a").await;
    f.shared.external.lock().unwrap().clear();
    assert_eq!(f.rt.active_connection_count(), 0);
    f.wait_long("sent", |f| !f.shared.sent().is_empty()).await;
    f.rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn h13_claude_on_the_computer_is_never_signalled() {
    let f = start_fixture_with("h13", true, HarnessId::Claude, fast_tuning()).await;
    let mut child = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    make_external(&f, Some(child.id())).await;
    let err = f
        .rpc(MethodName::TurnInterrupt, json!({ "sid": f.sid }), "op_h13")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CapabilityUnavailable);
    assert_eq!(err.data.unwrap()["hint"], "origin");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(child.try_wait().unwrap().is_none(), "still running");
    child.kill().unwrap();
    let _ = child.wait();
}

fn git(dir: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_repo(f: &Fixture) -> PathBuf {
    let dir = f.root.join("demo");
    git(&dir, &["init", "-q", "-b", "main"]);
    fs::write(dir.join("a.txt"), "one\n").unwrap();
    git(&dir, &["add", "."]);
    git(&dir, &["commit", "-q", "-m", "first"]);
    dir
}

#[tokio::test]
async fn h20_a_session_whose_first_message_fails_is_taken_back() {
    let f = start_fixture("h20", true).await;
    let dir = init_repo(&f);
    let wt_base = f.data.join("wt");
    f.rt.config.write().unwrap().worktree_dir = wt_base.to_string_lossy().into_owned();
    let before = f.rt.db.list_sessions().unwrap().len();
    let params = json!({
        "harness": "codex", "root": f.root, "path": "demo",
        "worktree": { "enabled": true, "branch": "agent/try" },
        "first": { "text": "go" }
    });
    for (op, spawn) in [("op_h20_send", false), ("op_h20_open", true)] {
        if spawn {
            f.shared.open_fails.store(1, Ordering::SeqCst);
        } else {
            *f.shared.fail_next.lock().unwrap() = Some(FailWith::Protocol);
        }
        f.rpc(MethodName::SessionCreate, params.clone(), op)
            .await
            .unwrap_err();
        assert_eq!(f.rt.db.list_sessions().unwrap().len(), before);
        let branches = std::process::Command::new("git")
            .current_dir(&dir)
            .args(["branch", "--list", "agent/*"])
            .output()
            .unwrap();
        assert!(branches.stdout.is_empty(), "branch and worktree are gone");
    }
    // The same request works once the engine does.
    let ok = f
        .rpc(MethodName::SessionCreate, params, "op_h20_ok")
        .await
        .unwrap();
    assert!(ok["sid"].is_string());
    assert_eq!(f.rt.db.list_sessions().unwrap().len(), before + 1);
}

#[cfg(unix)]
#[tokio::test]
async fn h21_stop_while_the_checkpoint_is_made_keeps_the_message_as_interrupted() {
    let f = start_fixture("h21", true).await;
    let dir = init_repo(&f);
    // Staging the changed file for the checkpoint takes a second.
    git(&dir, &["config", "filter.slow.clean", "sleep 1; cat"]);
    fs::write(dir.join(".gitattributes"), "*.txt filter=slow\n").unwrap();
    fs::write(dir.join("a.txt"), "two\n").unwrap();
    let send = {
        let (rt, ctx, sid) = (Arc::clone(&f.rt), f.ctx.clone(), f.sid.clone());
        tokio::spawn(async move {
            rt.dispatch_rpc(
                &ctx,
                MethodName::TurnSend,
                json!({ "sid": sid, "input": { "text": "wait", "refs": ["a.txt"] }, "when": "now" }),
                Some("op_h21".into()),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!send.is_finished(), "the checkpoint is still being made");
    let stop = f
        .rpc(
            MethodName::TurnInterrupt,
            json!({ "sid": f.sid }),
            "op_h21_stop",
        )
        .await
        .unwrap();
    assert_eq!(stop["state"], "requested");
    let res = send.await.unwrap().unwrap();
    assert!(f.shared.sent().is_empty(), "the engine never got it");
    let turns = f.rt.db.list_turns(&f.sid).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].id, res["turn"].as_str().unwrap());
    assert_eq!(turns[0].status, TurnStatus::Interrupted);
    assert!(f.items().iter().any(|i| i.turn == turns[0].id
        && matches!(&i.payload, ItemPayload::User { text, .. } if text == "wait")));
    assert_eq!(f.row().status, SessionStatus::Idle);
    f.send("second", "now", "op_h21_2").await;
    assert_eq!(f.shared.sent().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h22_concurrent_events_reach_a_client_in_seq_order() {
    let f = start_fixture("h22", true).await;
    let outbound = f.watch();
    // A large event takes long to serialize for the connections; small ones must not overtake it.
    let mut tasks = Vec::new();
    for (count, size) in [(40, 500_000), (400, 1), (400, 1)] {
        let (rt, sid) = (Arc::clone(&f.rt), f.sid.clone());
        tasks.push(tokio::task::spawn_blocking(move || {
            let body = json!({ "id": "x", "patch": { "text": "y".repeat(size) } });
            for _ in 0..count {
                rt.publish_event(EventKind::ItemUpdated, Some(&sid), body.clone())
                    .unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let seqs: Vec<u64> = frames(&outbound)
        .await
        .iter()
        .map(|e| e["seq"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs.len(), 840);
    assert!(seqs.windows(2).all(|w| w[0] < w[1]));
}

#[tokio::test]
async fn blob_sweep_is_daily_and_never_takes_a_referenced_blob() {
    let f = start_fixture("blobs", true).await;
    let day = 24 * 3600 * 1000;
    let id = |c: char| c.to_string().repeat(64);
    let add = |c: char, age_days: i64, ref_count: i64| {
        f.rt.db
            .upsert_blob(&BlobRow {
                id: id(c),
                mime: "image/png".into(),
                size: 1,
                name: None,
                created_at: now_ms() - age_days * day,
                ref_count,
                upload_state: "ready".into(),
            })
            .unwrap();
        fs::write(f.rt.blobs.blob_path(&id(c)), "x").unwrap();
    };
    add('a', 40, 1); // in a message
    add('b', 40, 1); // nowhere
    add('c', 20, 1); // nowhere, but young
    add('d', 40, 0); // attached to a queued message only
    add('e', 40, 0); // an upload nobody used
    f.rt.db
        .upsert_item(
            &f.sid,
            &reply("it", "t", 1, 1, &format!("see {}.", id('a'))),
        )
        .unwrap();
    f.rt.db
        .enqueue_message(
            "q",
            &f.sid,
            "dev_pad",
            &hub_proto::SendInput {
                text: "x".into(),
                attachments: Some(vec![id('d')]),
                refs: None,
                comments: None,
            },
            1,
            None,
        )
        .unwrap();
    assert!(f.rt.sweep_blobs().unwrap());
    let left: Vec<char> = "abcde"
        .chars()
        .filter(|c| f.rt.db.get_blob(&id(*c)).unwrap().is_some())
        .collect();
    assert_eq!(left, ['a', 'c', 'd']);
    assert!(!f.rt.blobs.blob_path(&id('b')).exists());
    assert!(f.rt.blobs.blob_path(&id('d')).exists());
    // The expensive part waits a day; expired uploads still go every time.
    add('b', 40, 1);
    add('e', 40, 0);
    assert!(!f.rt.sweep_blobs().unwrap());
    assert!(f.rt.db.get_blob(&id('b')).unwrap().is_some());
    assert!(f.rt.db.get_blob(&id('e')).unwrap().is_none());
}

#[tokio::test]
async fn zombie_reset_closes_open_items_and_says_why_the_queue_waits() {
    let f = start_fixture("zombie", true).await;
    f.start_running_turn("op_z").await;
    f.shared.emit(AdapterEvent::ApprovalRequested {
        item_id: "it_apr".into(),
        turn_id: f.turn_id(),
        approval_id: "apr".into(),
        akind: ApprovalKind::Command,
        title: "t".into(),
        body: "b".into(),
        preview: None,
        options: vec![ApprovalOption::Allow],
    });
    f.wait_status(SessionStatus::AwaitingApproval).await;
    f.queue_input(json!({ "text": "next" }), "op_z_q").await;
    // The next start after a crash.
    f.rt.db.reset_zombie_sessions().unwrap();
    let card = f.rt.db.get_item("it_apr").unwrap().unwrap();
    assert_eq!(card.status, ItemStatus::Done);
    assert!(matches!(
        card.payload,
        ItemPayload::Approval {
            state: ApprovalState::Cancelled,
            ..
        }
    ));
    let q = f.rt.db.list_queue(&f.sid).unwrap();
    assert_eq!(q[0].last_error.as_deref(), Some("PREVIOUS_TURN_FAILED"));
}

#[tokio::test]
async fn login_failure_asks_the_engine_again_and_never_delays_shutdown() {
    let mut tuning = fast_tuning();
    tuning.enable_maintenance_loop = true;
    let f = start_fixture_with("login", true, HarnessId::Codex, tuning).await;
    let state = |f: &Fixture| {
        f.rt.harness_infos()
            .into_iter()
            .find(|h| h.id == HarnessId::Codex)
            .unwrap()
            .state
    };
    let login_error = |f: &Fixture| {
        f.shared.emit(AdapterEvent::Notice {
            turn_id: "t".into(),
            level: NoticeLevel::Error,
            code: NoticeCode::HarnessError,
            data: Some(json!({ "code": "HARNESS_NOT_LOGGED_IN", "message": "expired" })),
        });
    };
    // The engine itself says it is fine: a key that is wrong in one project proves nothing.
    let probes = f.shared.probes.load(Ordering::SeqCst);
    login_error(&f);
    f.wait_long("asked again", |f| {
        f.shared.probes.load(Ordering::SeqCst) > probes
    })
    .await;
    assert_eq!(state(&f), HarnessState::Ready);
    f.shared.signed_out.store(true, Ordering::SeqCst);
    login_error(&f);
    f.wait_long("signed out", |f| state(f) == HarnessState::Error)
        .await;

    f.shared.slow_probe.store(true, Ordering::SeqCst);
    let probes = f.shared.probes.load(Ordering::SeqCst);
    login_error(&f);
    f.wait_long("probe under way", |f| {
        f.shared.probes.load(Ordering::SeqCst) > probes
    })
    .await;
    tokio::time::timeout(Duration::from_secs(8), f.rt.shutdown())
        .await
        .expect("a hanging probe does not hold up quitting");
}
