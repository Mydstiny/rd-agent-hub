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
use hub_core::storage::{DeviceRecord, now_ms};
use hub_proto::{
    ApprovalKind, Capabilities, ConnectionScope, DeviceKind, DeviceRole, HarnessId, HarnessState,
    Item, ItemPayload, ItemStatus, MethodName, ModeInfo, NormMode, PlanState, SessionConfig,
    SessionStatus, TurnStatus, UserVia,
};
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rd-hub-s3-core-{label}-{}",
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

fn make_ctx(dev: &DeviceRecord, locale: &str) -> RequestContext {
    RequestContext {
        conn_id: format!("conn-{}", dev.id),
        device: dev.clone(),
        peer_fingerprint: dev.fingerprint.clone(),
        matched_next_cert: false,
        scope: ConnectionScope::Full,
        locale: locale.to_string(),
    }
}

fn init_git_repo(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    let run = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {:?} failed", args);
    };
    run(&["init", "-b", "main"]);
    run(&["config", "user.email", "test@example.com"]);
    run(&["config", "user.name", "Test"]);
    run(&["config", "commit.gpgsign", "false"]);
    fs::write(dir.join("README.md"), "v1\n").unwrap();
    run(&["add", "README.md"]);
    run(&["commit", "-m", "chore: init repo"]);
}

struct PlanAndOneshotMockAdapter {
    id: HarnessId,
    oneshot_reply: Arc<Mutex<Result<String, String>>>,
    sent_texts: Arc<Mutex<Vec<String>>>,
    applied_modes: Arc<Mutex<Vec<String>>>,
    emit_plan_on_plan_mode: bool,
}

impl PlanAndOneshotMockAdapter {
    fn new(id: HarnessId, oneshot_reply: Result<String, String>) -> Self {
        Self {
            id,
            oneshot_reply: Arc::new(Mutex::new(oneshot_reply)),
            sent_texts: Arc::new(Mutex::new(Vec::new())),
            applied_modes: Arc::new(Mutex::new(Vec::new())),
            emit_plan_on_plan_mode: true,
        }
    }
}

struct PlanMockLive {
    native_id: String,
    tx: mpsc::UnboundedSender<AdapterEvent>,
    config: SessionConfig,
    sent_texts: Arc<Mutex<Vec<String>>>,
    applied_modes: Arc<Mutex<Vec<String>>>,
    emit_plan_on_plan_mode: bool,
    turn_idx: u32,
}

#[async_trait]
impl HarnessAdapter for PlanAndOneshotMockAdapter {
    fn id(&self) -> HarnessId {
        self.id
    }

    async fn probe(&self, _env: &hub_adapters::LoginEnv) -> ProbeResult {
        ProbeResult {
            id: self.id,
            installed: true,
            executable: Some(PathBuf::from("/fake/codex")),
            version: Some("0.171.0".into()),
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: Capabilities {
                modes: vec![
                    ModeInfo {
                        id: "read_only".into(),
                        norm: NormMode::ReadOnly,
                        rank: 0,
                        label_key: "mode.read_only".into(),
                    },
                    ModeInfo {
                        id: "plan".into(),
                        norm: NormMode::Plan,
                        rank: 0,
                        label_key: "mode.plan".into(),
                    },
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
                    ModeInfo {
                        id: "full".into(),
                        norm: NormMode::Full,
                        rank: 3,
                        label_key: "mode.full".into(),
                    },
                ],
                ..Capabilities::default()
            },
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
        let mode = spec.config.mode.unwrap_or_else(|| "auto_edit".into());
        let norm = match mode.as_str() {
            "read_only" => NormMode::ReadOnly,
            "plan" => NormMode::Plan,
            "ask" => NormMode::Ask,
            "full" => NormMode::Full,
            _ => NormMode::AutoEdit,
        };
        Ok(Box::new(PlanMockLive {
            native_id: format!("native_{}", ulid::Ulid::new()),
            tx: sink,
            config: SessionConfig {
                model: spec.config.model,
                effort: spec.config.effort,
                mode,
                norm,
                fast: spec.config.fast,
            },
            sent_texts: Arc::clone(&self.sent_texts),
            applied_modes: Arc::clone(&self.applied_modes),
            emit_plan_on_plan_mode: self.emit_plan_on_plan_mode,
            turn_idx: 0,
        }))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        Ok(Vec::new())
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
        match self.oneshot_reply.lock().unwrap().clone() {
            Ok(s) => Ok(s),
            Err(e) => Err(AdapterError::Protocol(e)),
        }
    }
}

#[async_trait]
impl LiveSession for PlanMockLive {
    fn native_id(&self) -> &str {
        &self.native_id
    }

    async fn send(&mut self, input: UserInput, _mode: SendMode) -> AdapterResult<TurnRef> {
        self.sent_texts.lock().unwrap().push(input.text.clone());
        self.turn_idx += 1;
        let tid = format!("turn_{}", self.turn_idx);
        let ts = now_ms();
        let _ = self.tx.send(AdapterEvent::TurnStarted {
            turn_id: tid.clone(),
            index: self.turn_idx,
            started_at: ts,
        });
        let _ = self.tx.send(AdapterEvent::ItemCompleted {
            item: Item {
                id: format!("{}_u_{}", self.native_id, self.turn_idx),
                turn: tid.clone(),
                seq: 0,
                ts,
                status: ItemStatus::Done,
                agent: None,
                payload: ItemPayload::User {
                    text: input.text,
                    attachments: Vec::new(),
                    refs: Vec::new(),
                    via: UserVia::Device,
                    device: None,
                },
            },
        });
        if self.emit_plan_on_plan_mode && self.config.norm == NormMode::Plan {
            let _ = self.tx.send(AdapterEvent::ItemCompleted {
                item: Item {
                    id: format!("{}_plan_{}", self.native_id, self.turn_idx),
                    turn: tid.clone(),
                    seq: 0,
                    ts: ts + 1,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Plan {
                        markdown: "1. Edit main.rs\n2. Run tests".into(),
                        state: PlanState::Proposed,
                    },
                },
            });
        } else {
            let _ = self.tx.send(AdapterEvent::ItemCompleted {
                item: Item {
                    id: format!("{}_a_{}", self.native_id, self.turn_idx),
                    turn: tid.clone(),
                    seq: 0,
                    ts: ts + 1,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Assistant {
                        text: "Executed.".into(),
                    },
                },
            });
        }
        let _ = self.tx.send(AdapterEvent::TurnCompleted {
            turn_id: tid.clone(),
            status: TurnStatus::Completed,
            ended_at: ts + 2,
        });
        Ok(TurnRef { turn_id: tid })
    }

    async fn interrupt(&mut self) -> AdapterResult<()> {
        Ok(())
    }

    async fn answer_approval(
        &mut self,
        _approval_id: &str,
        _decision: ApprovalDecision,
    ) -> AdapterResult<()> {
        panic!("synthetic plan approval MUST NOT call live.answer_approval!");
    }

    async fn answer_question(
        &mut self,
        _question_id: &str,
        _answers: QuestionAnswers,
    ) -> AdapterResult<()> {
        Ok(())
    }

    async fn set_config(&mut self, patch: ConfigPatch) -> AdapterResult<AppliedConfig> {
        if let Some(m) = patch.mode {
            self.applied_modes.lock().unwrap().push(m.clone());
            self.config.norm = match m.as_str() {
                "read_only" => NormMode::ReadOnly,
                "plan" => NormMode::Plan,
                "ask" => NormMode::Ask,
                "full" => NormMode::Full,
                _ => NormMode::AutoEdit,
            };
            self.config.mode = m;
        }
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

async fn wait_for_status(
    rt: &HubRuntime,
    sid: &str,
    expected: SessionStatus,
    timeout: Duration,
) -> hub_core::storage::SessionRow {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let row = rt.db.get_session(sid).unwrap().unwrap();
        if row.summary.status == expected {
            return row;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for status {expected:?} (current: {:?})",
            row.summary.status
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_turn_count(
    rt: &HubRuntime,
    sid: &str,
    min_turns: u32,
    timeout: Duration,
) -> hub_core::storage::SessionRow {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let row = rt.db.get_session(sid).unwrap().unwrap();
        if row.summary.turn_count >= min_turns && row.summary.status != SessionStatus::Running {
            return row;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for turn_count >= {min_turns} (turns={}, status={:?})",
            row.summary.turn_count,
            row.summary.status
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn p2_04_codex_synthetic_plan_approval_allow_clamps_cap_and_deny_sends_note() {
    let tmp = make_temp_dir("synth-plan");
    let root = tmp.join("workspace");
    let repo = root.join("demo");
    init_git_repo(&repo);

    let mock = Arc::new(PlanAndOneshotMockAdapter::new(
        HarnessId::Codex,
        Ok("ok".into()),
    ));
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.join("hub-data")),
        fast_tuning(),
        vec![mock.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&root).unwrap();
    rt.set_global_cap(NormMode::Full).unwrap();

    // Device 1 has full cap -> starts session in `full`, then switches into `plan`
    let dev_full = seed_device(&rt, "dev_full", "iPad", None);
    let ctx_full = make_ctx(&dev_full, "en-US");
    // Device 2 has cap=AutoEdit and locale=zh-CN -> approving plan MUST clamp `full` -> `auto_edit`!
    let dev_capped = seed_device(&rt, "dev_cap", "Mate80", Some(NormMode::AutoEdit));
    let ctx_zh = make_ctx(&dev_capped, "zh-CN");

    let created = rt
        .dispatch_rpc(
            &ctx_full,
            MethodName::SessionCreate,
            json!({
                "harness": "codex",
                "root": root,
                "path": "demo",
                "title": "Plan Demo",
                "config": { "mode": "full" }
            }),
            Some("op_sp_create".into()),
        )
        .await
        .unwrap();
    let sid = created["sid"].as_str().unwrap().to_string();

    // Switch into plan mode (records pre_plan_mode = full)
    rt.dispatch_rpc(
        &ctx_full,
        MethodName::SessionConfig,
        json!({ "sid": sid, "mode": "plan" }),
        Some("op_sp_cfg1".into()),
    )
    .await
    .unwrap();

    // Send a turn in plan mode -> emits proposed PlanItem -> Hub synthesizes ApprovalKind::Plan!
    rt.dispatch_rpc(
        &ctx_full,
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "design the refactor" }, "when": "now" }),
        Some("op_sp_send1".into()),
    )
    .await
    .unwrap();

    let row = wait_for_status(
        &rt,
        &sid,
        SessionStatus::AwaitingApproval,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(row.summary.pending.approvals, 1);

    let items = rt.db.list_all_items(&sid).unwrap();
    let (approval_id, plan_item_id) = items
        .iter()
        .find_map(|it| match &it.payload {
            ItemPayload::Approval {
                approval_id,
                akind: ApprovalKind::Plan,
                body,
                ..
            } => Some((approval_id.clone(), body.clone())),
            _ => None,
        })
        .expect("synthesized plan approval item");

    // Device 2 (cap=AutoEdit, locale=zh-CN) approves the plan!
    rt.dispatch_rpc(
        &ctx_zh,
        MethodName::ApprovalAnswer,
        json!({
            "sid": sid,
            "approvalId": approval_id,
            "decision": "allow"
        }),
        Some("op_sp_allow".into()),
    )
    .await
    .unwrap();
    let row_after = wait_for_turn_count(&rt, &sid, 2, Duration::from_secs(5)).await;

    // 1. PlanItem state updated to Approved
    let plan_after = rt.db.get_item(&plan_item_id).unwrap().unwrap();
    assert!(matches!(
        plan_after.payload,
        ItemPayload::Plan {
            state: PlanState::Approved,
            ..
        }
    ));
    // 2. Mode switched back from `plan` to `auto_edit` (clamped from `full` by device cap!)
    assert_eq!(row_after.summary.config.mode, "auto_edit");
    assert_eq!(row_after.summary.config.norm, NormMode::AutoEdit);
    // 3. Localized Chinese proceed prompt dispatched
    let sent = mock.sent_texts.lock().unwrap().clone();
    assert_eq!(
        sent.last().map(String::as_str),
        Some("请按以上计划开始执行。")
    );

    // Now test Deny + note: switch back to plan mode, get another synthetic approval, deny with note
    rt.dispatch_rpc(
        &ctx_zh,
        MethodName::SessionConfig,
        json!({ "sid": sid, "mode": "plan" }),
        Some("op_sp_cfg2".into()),
    )
    .await
    .unwrap();
    rt.dispatch_rpc(
        &ctx_zh,
        MethodName::TurnSend,
        json!({ "sid": sid, "input": { "text": "plan v2" }, "when": "now" }),
        Some("op_sp_send2".into()),
    )
    .await
    .unwrap();
    let _ = wait_for_status(
        &rt,
        &sid,
        SessionStatus::AwaitingApproval,
        Duration::from_secs(5),
    )
    .await;

    let items2 = rt.db.list_all_items(&sid).unwrap();
    let approval_id_2 = items2
        .iter()
        .rev()
        .find_map(|it| match &it.payload {
            ItemPayload::Approval {
                approval_id,
                akind: ApprovalKind::Plan,
                state: hub_proto::ApprovalState::Pending,
                ..
            } => Some(approval_id.clone()),
            _ => None,
        })
        .expect("second synthesized plan approval");

    rt.dispatch_rpc(
        &ctx_full,
        MethodName::ApprovalAnswer,
        json!({
            "sid": sid,
            "approvalId": approval_id_2,
            "decision": "deny",
            "note": "Also handle empty input"
        }),
        Some("op_sp_deny".into()),
    )
    .await
    .unwrap();
    let row_denied = wait_for_turn_count(&rt, &sid, 4, Duration::from_secs(5)).await;

    // Mode stays in `plan`, and the note is dispatched as a turn
    assert_eq!(row_denied.summary.config.norm, NormMode::Plan);
    let sent2 = mock.sent_texts.lock().unwrap().clone();
    assert_eq!(
        sent2.last().map(String::as_str),
        Some("Also handle empty input")
    );

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn p1_18_git_draft_and_session_handoff_use_oneshot_with_local_fallback() {
    let tmp = make_temp_dir("oneshot-wiring");
    let root = tmp.join("workspace");
    let repo = root.join("demo");
    init_git_repo(&repo);
    fs::write(repo.join("README.md"), "v2 updated\n").unwrap();

    let mock_ok = Arc::new(PlanAndOneshotMockAdapter::new(
        HarnessId::Codex,
        Ok("```\nfeat: update readme greeting\n```".into()),
    ));
    let mock_fail = Arc::new(PlanAndOneshotMockAdapter::new(
        HarnessId::Claude,
        Err("cli offline".into()),
    ));

    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(tmp.join("hub-data")),
        fast_tuning(),
        vec![mock_ok.clone(), mock_fail.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&root).unwrap();
    let dev = seed_device(&rt, "dev1", "Phone", None);
    let ctx = make_ctx(&dev, "en-US");

    // 1. Adapter with working oneshot -> git.draft uses oneshot (fallback=None, fences stripped)
    let sid_ok = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "codex", "root": root, "path": "demo", "title": "OK Src" }),
            Some("op_os_c1".into()),
        )
        .await
        .unwrap()["sid"]
        .as_str()
        .unwrap()
        .to_string();
    let draft_ok = rt
        .dispatch_rpc(
            &ctx,
            MethodName::GitDraft,
            json!({ "sid": sid_ok }),
            Some("op_os_d1".into()),
        )
        .await
        .unwrap();
    assert_eq!(draft_ok["message"], "feat: update readme greeting");
    assert!(draft_ok.get("fallback").is_none() || draft_ok["fallback"].is_null());

    // Add a turn to sid_ok and handoff -> uses oneshot summary!
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": sid_ok, "input": { "text": "fix bug" }, "when": "now" }),
        Some("op_os_s1".into()),
    )
    .await
    .unwrap();
    let _ = wait_for_turn_count(&rt, &sid_ok, 1, Duration::from_secs(5)).await;
    *mock_ok.oneshot_reply.lock().unwrap() = Ok("Goal: fix bug. Done: edited README.md.".into());
    let ho_ok = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionHandoff,
            json!({ "sid": sid_ok, "to": "claude", "carry": { "summary": true, "todos": false, "worktree": false } }),
            Some("op_os_h1".into()),
        )
        .await
        .unwrap();
    let ho_ok_sid = ho_ok["sid"].as_str().unwrap().to_string();
    let _ = wait_for_turn_count(&rt, &ho_ok_sid, 1, Duration::from_secs(5)).await;
    let ho_ok_items = rt.db.list_all_items(&ho_ok_sid).unwrap();
    assert!(ho_ok_items.iter().any(|i| matches!(
        &i.payload,
        ItemPayload::User { text, via: UserVia::Handoff, .. }
            if text.contains("Goal: fix bug. Done: edited README.md.")
    )));

    // 2. Adapter whose oneshot fails -> git.draft falls back cleanly (fallback=true)
    let sid_fail = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionCreate,
            json!({ "harness": "claude", "root": root, "path": "demo", "title": "Fail Src" }),
            Some("op_os_c2".into()),
        )
        .await
        .unwrap()["sid"]
        .as_str()
        .unwrap()
        .to_string();
    let draft_fb = rt
        .dispatch_rpc(
            &ctx,
            MethodName::GitDraft,
            json!({ "sid": sid_fail }),
            Some("op_os_d2".into()),
        )
        .await
        .unwrap();
    assert_eq!(draft_fb["fallback"], true);
    assert!(
        draft_fb["message"]
            .as_str()
            .unwrap()
            .contains("Update README.md")
    );

    // Handoff from failing oneshot falls back cleanly to local structured summary!
    rt.dispatch_rpc(
        &ctx,
        MethodName::TurnSend,
        json!({ "sid": sid_fail, "input": { "text": "local summary check" }, "when": "now" }),
        Some("op_os_s2".into()),
    )
    .await
    .unwrap();
    let _ = wait_for_turn_count(&rt, &sid_fail, 1, Duration::from_secs(5)).await;
    let ho_fb = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionHandoff,
            json!({ "sid": sid_fail, "to": "codex", "carry": { "summary": true, "todos": false, "worktree": false } }),
            Some("op_os_h2".into()),
        )
        .await
        .unwrap();
    let ho_fb_sid = ho_fb["sid"].as_str().unwrap().to_string();
    let _ = wait_for_turn_count(&rt, &ho_fb_sid, 1, Duration::from_secs(5)).await;
    let ho_fb_items = rt.db.list_all_items(&ho_fb_sid).unwrap();
    assert!(ho_fb_items.iter().any(|i| matches!(
        &i.payload,
        ItemPayload::User { text, via: UserVia::Handoff, .. }
            if text.contains("local summary check")
    )));

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&tmp);
}
