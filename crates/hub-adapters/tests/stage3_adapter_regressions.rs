use base64::Engine as _;
use hub_adapters::agy::AgyAdapter;
use hub_adapters::claude::{
    ClaudeAdapter, claude_capabilities, filter_safe_claude_suggestions, parse_claude_agents_json,
    parse_claude_history_items,
};
use hub_adapters::codex::{CodexAdapter, codex_backoff_duration, parse_codex_rollout_entries};
use hub_adapters::common::{
    CapabilityDowngradeCache, IncrementalJsonlCursor, JsonRpcClient, encode_dsh_project_key,
    read_jsonl_or_zstd,
};
use hub_adapters::dsh::{
    DshAdapter, dsh_capabilities, encode_dsh_model_value, parse_dsh_history_items,
    parse_dsh_presets_from_dump,
};
use hub_adapters::pi::PiAdapter;
use hub_adapters::testing::fake_proc::{FakeProcessSpawner, FixtureStep};
use hub_adapters::{
    AdapterError, AdapterEvent, ApprovalDecision, ConfigPatch, HarnessAdapter, ItemRef, ListQuery,
    LoginEnv, OpenSpec, PageReq, QuestionAnswers, RewindOutcome, SendMode, TurnRef, UserInput,
};
use hub_proto::{
    ApprovalOption, BlobRef, Capabilities, HarnessId, ItemPayload, NativeQueueCap, NormMode,
    NoticeCode, QuestionAnswer, RewindCap, StreamingCap, TurnStatus,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rd-hub-s3-{label}-{}",
        ulid::Ulid::new().to_string().to_lowercase()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

async fn collect_events_until(
    rx: &mut mpsc::UnboundedReceiver<AdapterEvent>,
    timeout: Duration,
    mut pred: impl FnMut(&AdapterEvent) -> bool,
) -> Vec<AdapterEvent> {
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Some(ev)) => {
                let done = pred(&ev);
                events.push(ev);
                if done {
                    break;
                }
            }
            _ => break,
        }
    }
    events
}

// ---------------------------------------------------------------------------
// P1-12: JsonRpcClient::request_with_timeout(None) vs Some(timeout)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn p1_12_jsonrpc_request_with_timeout_supports_unbounded_prompt() {
    let spawner = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "method": "slow/prompt" }),
        },
        FixtureStep::SleepMs { ms: 160 },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": { "stopReason": "end_turn" } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "too/slow" }),
        },
        FixtureStep::SleepMs { ms: 300 },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": { "ok": true } }),
        },
    ]);
    let io = hub_adapters::common::ProcessSpawner::spawn(
        spawner.as_ref(),
        hub_adapters::common::SpawnRequest {
            program: PathBuf::from("/fake/acp"),
            args: vec![],
            cwd: PathBuf::from("/tmp"),
            env: LoginEnv::default(),
            extra_env: vec![],
        },
    )
    .await
    .unwrap();

    let (client, _rx) = JsonRpcClient::start(io);

    // Unbounded timeout (None) waits past 160ms and returns Ok.
    let ok = client
        .request_with_timeout("slow/prompt", json!({}), None)
        .await
        .unwrap();
    assert_eq!(ok["stopReason"], "end_turn");

    // Bounded short timeout (50ms) fails cleanly on 300ms delay.
    let err = client
        .request_with_timeout("too/slow", json!({}), Some(Duration::from_millis(50)))
        .await
        .unwrap_err();
    assert!(
        matches!(err, AdapterError::Protocol(ref m) if m.contains("timed out")),
        "expected timeout error, got {err:?}"
    );
    client.shutdown().await;
}

// ---------------------------------------------------------------------------
// P1-13 & P3-04: DSH contract fixes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn p1_13_p3_04_dsh_contract_presets_pool_images_models_replace_and_project_key() {
    // 1. Truthful capabilities: StreamingCap::Coarse & env.commands == false
    let caps = dsh_capabilities(vec![]);
    assert_eq!(caps.streaming, StreamingCap::Coarse);
    assert!(!caps.env.commands);

    // 2. projectKey UTF-16 ~XXXX escaping (P3-04)
    let key = encode_dsh_project_key(Path::new("/Users/me/my_proj"));
    assert!(key.starts_with("--") && key.ends_with("--"));
    assert!(key.contains("my_proj"));

    // 3. Opaque model encoding JSON.stringify([provider, model])
    assert_eq!(
        encode_dsh_model_value("deepseek/deepseek-reasoner"),
        "[\"deepseek\",\"deepseek-reasoner\"]"
    );
    assert_eq!(
        encode_dsh_model_value("[\"anthropic\",\"claude-sonnet\"]"),
        "[\"anthropic\",\"claude-sonnet\"]"
    );

    // 4. Nested YAML sandbox/approval preset parsing
    let dump = r#"
presets:
  strict:
    sandbox: read-only
    approval: on-request
  dev:
    sandbox: workspace-write
    approval: on-request
  yolo:
    sandbox: danger-full-access
    approval: never
"#;
    let modes = parse_dsh_presets_from_dump(dump);
    assert!(
        modes
            .iter()
            .any(|m| m.id == "strict" && m.norm == NormMode::Ask)
    );
    assert!(
        modes
            .iter()
            .any(|m| m.id == "dev" && m.norm == NormMode::AutoEdit)
    );
    assert!(
        modes
            .iter()
            .any(|m| m.id == "yolo" && m.norm == NormMode::Full)
    );

    // 5. Real session.jsonl + session.jsonl.zstd parsing with event.data, time & surfaceOp replace
    let tmp = make_temp_dir("dsh-hist");
    let jsonl_path = tmp.join("session.jsonl");
    let lines = [
        json!({ "type": "session", "id": "dsh_s1", "cwd": "/tmp/demo", "time": 1_700_000_000_000i64 }),
        json!({ "type": "user/message", "seq": 1, "time": 1_700_000_001_000i64, "data": { "text": "hello dsh" } }),
        json!({ "type": "assistant/message", "seq": 2, "time": 1_700_000_002_000i64, "data": { "text": "draft v1" } }),
        json!({ "type": "assistant/message", "seq": 3, "time": 1_700_000_003_000i64, "data": { "text": "draft v2" } }),
        json!({
            "type": "session/compaction",
            "seq": 4,
            "time": 1_700_000_004_000i64,
            "surfaceOp": { "op": "replace", "start": 2, "end": 3 },
            "data": { "summary": "compacted summary" }
        }),
    ];
    let mut body = String::new();
    for l in &lines {
        body.push_str(&serde_json::to_string(l).unwrap());
        body.push('\n');
    }
    fs::write(&jsonl_path, &body).unwrap();
    let parsed = parse_dsh_history_items(&jsonl_path, "dsh_s1").unwrap();
    assert_eq!(
        parsed.len(),
        2,
        "surfaceOp replace must drop replaced range"
    );
    assert_eq!(parsed[0].ts, 1_700_000_001_000);
    assert!(matches!(
        &parsed[1].payload,
        ItemPayload::Notice {
            code: NoticeCode::Compacted,
            ..
        }
    ));

    let zstd_path = tmp.join("session.jsonl.zstd");
    let compressed = zstd::stream::encode_all(body.as_bytes(), 1).unwrap();
    fs::write(&zstd_path, compressed).unwrap();
    let parsed_zstd = parse_dsh_history_items(&zstd_path, "dsh_s1").unwrap();
    assert_eq!(parsed_zstd.len(), 2);

    // 6. Live ACP session: base64 image block, opaque model value, approval detail from active_tools, and per-preset pooling
    let png_path = tmp.join("sample.png");
    let png_bytes = b"\x89PNG\r\n\x1a\nFAKEPNG";
    fs::write(&png_path, png_bytes).unwrap();
    let expected_b64 = base64::engine::general_purpose::STANDARD.encode(png_bytes);

    let spawner = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "method": "initialize" }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": { "protocolVersion": 1 } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/new" }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": { "sessionId": "dsh_live_1" } }),
        },
        FixtureStep::In {
            expect: json!({
                "method": "session/set_config_option",
                "params": {
                    "sessionId": "dsh_live_1",
                    "configId": "model",
                    "value": "[\"deepseek\",\"deepseek-chat\"]"
                }
            }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        FixtureStep::In {
            expect: json!({
                "method": "session/prompt",
                "params": {
                    "sessionId": "dsh_live_1",
                    "prompt": [
                        { "type": "text", "text": "inspect image" },
                        { "type": "image", "data": expected_b64, "mimeType": "image/png" }
                    ]
                }
            }),
        },
        // Emit tool_call detail first, then permission request containing ONLY toolCallId
        FixtureStep::Out {
            line: json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "dsh_live_1",
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc_1",
                        "title": "Run cargo test",
                        "kind": "execute",
                        "rawInput": { "command": "cargo test" }
                    }
                }
            }),
        },
        FixtureStep::Out {
            line: json!({
                "jsonrpc": "2.0",
                "id": 91,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "dsh_live_1",
                    "toolCall": { "toolCallId": "tc_1" },
                    "options": [
                        { "optionId": "allow_once", "kind": "allow_once" },
                        { "optionId": "reject_once", "kind": "reject_once" }
                    ]
                }
            }),
        },
        FixtureStep::In {
            expect: json!({
                "id": 91,
                "result": { "outcome": { "outcome": "selected", "optionId": "allow_once" } }
            }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": 4, "result": { "stopReason": "end_turn" } }),
        },
        // Second session with SAME preset MUST reuse pooled daemon (no second initialize!)
        FixtureStep::In {
            expect: json!({ "method": "session/new" }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": { "sessionId": "dsh_live_2" } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/close", "params": { "sessionId": "dsh_live_1" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/close", "params": { "sessionId": "dsh_live_2" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
    ]);

    let adapter = DshAdapter::with_spawner(
        spawner.clone(),
        tmp.join("dsh-home"),
        Some("/fake/dsh".into()),
    );
    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let mut s1 = adapter
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("default".into()),
                    ..Default::default()
                },
            },
            tx1,
        )
        .await
        .unwrap();

    s1.set_config(ConfigPatch {
        model: Some("deepseek/deepseek-chat".into()),
        ..Default::default()
    })
    .await
    .unwrap();

    s1.send(
        UserInput {
            text: "inspect image".into(),
            attachment_paths: vec![(
                BlobRef {
                    id: "b1".into(),
                    mime: "image/png".into(),
                    size: png_bytes.len() as u64,
                    name: Some("sample.png".into()),
                    width: None,
                    height: None,
                },
                png_path,
            )],
            refs: vec![],
        },
        SendMode::New,
    )
    .await
    .unwrap();

    let evs = collect_events_until(&mut rx1, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let approval = evs
        .iter()
        .find_map(|e| match e {
            AdapterEvent::ApprovalRequested {
                approval_id,
                title,
                body,
                ..
            } => Some((approval_id.clone(), title.clone(), body.clone())),
            _ => None,
        })
        .expect("expected ApprovalRequested");
    assert!(
        approval.1.contains("cargo test"),
        "approval title should come from active_tools, got: {}",
        approval.1
    );
    assert!(
        approval.2.contains("cargo test"),
        "approval body should include tool rawInput, got: {}",
        approval.2
    );

    s1.answer_approval(
        &approval.0,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();
    let done = collect_events_until(&mut rx1, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(done.iter().any(|e| matches!(
        e,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Completed,
            ..
        }
    )));

    // Open a second session on the same preset -> MUST reuse the existing ACP process!
    let (tx2, _rx2) = mpsc::unbounded_channel();
    let s2 = adapter
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("default".into()),
                    ..Default::default()
                },
            },
            tx2,
        )
        .await
        .unwrap();
    assert_eq!(s2.native_id(), "dsh_live_2");
    assert_eq!(
        spawner.captured_spawns().len(),
        1,
        "same preset must reuse pooled ACP process instead of respawning"
    );

    let _ = s1.close().await;
    let _ = s2.close().await;
    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------------------
// P1-14 & P3-04: pi contract fixes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn p1_14_p3_04_pi_agent_settled_compaction_real_entry_ids_queue_and_models() {
    let tmp = make_temp_dir("pi-s3");
    let spawner = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "type": "get_state" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "response", "id": "$last_id", "command": "get_state", "success": true, "data": { "sessionId": "pi_real_1" } }),
        },
        FixtureStep::In {
            expect: json!({ "type": "get_available_models" }),
        },
        FixtureStep::Out {
            line: json!({
                "type": "response",
                "id": "$last_id",
                "command": "get_available_models",
                "success": true,
                "data": {
                    "models": [
                        { "id": "claude-sonnet-4", "name": "Claude Sonnet 4", "provider": "anthropic", "reasoning": true }
                    ]
                }
            }),
        },
        FixtureStep::In {
            expect: json!({ "type": "get_commands" }),
        },
        FixtureStep::Out {
            line: json!({
                "type": "response",
                "id": "$last_id",
                "command": "get_commands",
                "success": true,
                "data": {
                    "commands": [
                        { "name": "review", "description": "Review code", "source": "prompt" }
                    ]
                }
            }),
        },
        // Turn 1: agent_end must NOT complete turn; agent_settled{aborted:false} DOES.
        FixtureStep::In {
            expect: json!({ "type": "prompt", "message": "hello pi" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "response", "id": "$last_id", "command": "prompt", "success": true }),
        },
        FixtureStep::Out {
            line: json!({ "type": "agent_start" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "entry_appended", "entry": { "id": "ent_u1", "type": "message", "role": "user" } }),
        },
        FixtureStep::Out {
            line: json!({ "type": "message_start", "message": { "id": "ent_u1", "role": "user", "content": "hello pi" } }),
        },
        FixtureStep::Out {
            line: json!({ "type": "queue_update", "steering": [], "followUp": ["next step"] }),
        },
        FixtureStep::Out {
            line: json!({ "type": "compaction_end", "aborted": false }),
        },
        FixtureStep::Out {
            line: json!({ "type": "agent_end" }),
        },
        FixtureStep::SleepMs { ms: 40 },
        FixtureStep::Out {
            line: json!({ "type": "agent_settled", "aborted": true }),
        },
        // clear_queue via remove_native_queued("*")
        FixtureStep::In {
            expect: json!({ "type": "clear_queue" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "response", "id": "$last_id", "command": "clear_queue", "success": true }),
        },
        // set_model with known provider from get_available_models
        FixtureStep::In {
            expect: json!({ "type": "set_model", "provider": "anthropic", "modelId": "claude-sonnet-4" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "response", "id": "$last_id", "command": "set_model", "success": true }),
        },
        // fork at real entryId -> calls get_state for real new sessionId
        FixtureStep::In {
            expect: json!({ "type": "fork", "entryId": "ent_u1" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "response", "id": "$last_id", "command": "fork", "success": true, "data": { "text": "hello pi", "cancelled": false } }),
        },
        FixtureStep::In {
            expect: json!({ "type": "get_state" }),
        },
        FixtureStep::Out {
            line: json!({ "type": "response", "id": "$last_id", "command": "get_state", "success": true, "data": { "sessionId": "pi_real_forked_2" } }),
        },
    ]);

    let adapter =
        PiAdapter::with_spawner(spawner, tmp.join("pi-sessions"), Some("/fake/pi".into()));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch::default(),
            },
            tx,
        )
        .await
        .unwrap();

    // Give background get_available_models / get_commands a moment to settle
    tokio::time::sleep(Duration::from_millis(60)).await;
    let models = adapter.models(&tmp).await.unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "anthropic/claude-sonnet-4");
    let env = adapter.environment(&tmp).await.unwrap();
    assert!(env.env.commands.iter().any(|c| c.name == "review"));

    sess.send(
        UserInput {
            text: "hello pi".into(),
            ..Default::default()
        },
        SendMode::New,
    )
    .await
    .unwrap();

    let evs = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    // Compaction notice emitted from compaction_end
    assert!(evs.iter().any(|e| matches!(
        e,
        AdapterEvent::Notice {
            code: NoticeCode::Compacted,
            ..
        }
    )));
    // TurnCompleted must reflect agent_settled { aborted: true } -> Interrupted!
    let completed: Vec<_> = evs
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::TurnCompleted { status, .. } => Some(*status),
            _ => None,
        })
        .collect();
    assert_eq!(completed, vec![TurnStatus::Interrupted]);

    // Queue tracked from queue_update; single-item remove rejected; "*" calls clear_queue
    assert_eq!(sess.native_queue().await.unwrap().len(), 1);
    assert!(matches!(
        sess.remove_native_queued("pi_fu_0").await,
        Err(AdapterError::Unsupported(_))
    ));
    sess.remove_native_queued("*").await.unwrap();
    assert!(sess.native_queue().await.unwrap().is_empty());

    // set_config refuses unknown model without provider (NEVER sends hardcoded "default")
    let bad_cfg = sess
        .set_config(ConfigPatch {
            model: Some("unknown-unmapped-model".into()),
            ..Default::default()
        })
        .await;
    assert!(bad_cfg.is_err());

    // set_config succeeds using learned provider "anthropic"
    sess.set_config(ConfigPatch {
        model: Some("claude-sonnet-4".into()),
        ..Default::default()
    })
    .await
    .unwrap();

    // Missing entryId MUST return NotFound (never fabricate UUID)
    let bad_fork = sess
        .fork(Some(ItemRef {
            item_id: "nonexistent_item".into(),
        }))
        .await;
    assert!(matches!(bad_fork, Err(AdapterError::NotFound(_))));

    // Real entryId forks and obtains real sessionId via get_state
    let user_item_id = evs
        .iter()
        .find_map(|e| match e {
            AdapterEvent::ItemCompleted { item }
                if matches!(item.payload, ItemPayload::User { .. }) =>
            {
                Some(item.id.clone())
            }
            _ => None,
        })
        .expect("user item id");
    let forked = sess
        .fork(Some(ItemRef {
            item_id: user_item_id,
        }))
        .await
        .unwrap();
    assert_eq!(forked.native_id, "pi_real_forked_2");

    let _ = sess.close().await;
    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------------------
// P1-15 & P3-04: Claude truthful caps, safe AllowTurn, native queue, steer, history
// ---------------------------------------------------------------------------

#[tokio::test]
async fn p1_15_p3_04_claude_truthful_caps_safe_allow_turn_native_queue_steer_and_history() {
    // 1. Truthful caps: fork=false, rewind=false, native_queue=true
    let caps = claude_capabilities();
    assert!(!caps.fork);
    assert_eq!(caps.rewind_conversation, RewindCap::Bool(false));
    assert_eq!(caps.native_queue, NativeQueueCap::Bool(true));

    // 2. Cap-constrained permission_suggestions filtering (never escalates past Ask)
    let raw_suggestions = vec![
        json!({ "type": "setMode", "mode": "acceptEdits", "destination": "session" }),
        json!({ "type": "addRules", "rules": [{ "toolName": "Bash" }], "destination": "userSettings" }),
        json!({ "type": "addRules", "rules": [{ "toolName": "Read" }], "destination": "session" }),
    ];
    let under_ask = filter_safe_claude_suggestions(&raw_suggestions, NormMode::Ask);
    assert_eq!(under_ask.len(), 1);
    assert_eq!(under_ask[0]["type"], "addRules");
    let under_auto = filter_safe_claude_suggestions(&raw_suggestions, NormMode::AutoEdit);
    assert_eq!(under_auto.len(), 2);

    // 3. `claude agents --json` parsing
    let agents = parse_claude_agents_json(
        r#"[{"sessionId":"cl_ext_1","pid":4242,"status":"running"},{"id":"cl_ext_2","active":false}]"#,
    );
    assert_eq!(agents.len(), 2);
    assert!(agents[0].busy);
    assert_eq!(agents[0].pid, Some(4242));
    assert!(!agents[1].busy);

    // 4. History parser: custom-title, isMeta skipped, tool_result pairing, subagents/
    let tmp = make_temp_dir("claude-hist");
    let main_log = tmp.join("sess_abc.jsonl");
    fs::write(
        &main_log,
        concat!(
            "{\"type\":\"custom-title\",\"customTitle\":\"Custom Title\",\"sessionId\":\"sess_abc\",\"cwd\":\"/tmp\"}\n",
            "{\"type\":\"user\",\"isMeta\":true,\"uuid\":\"u_meta\",\"message\":{\"role\":\"user\",\"content\":\"system meta\"}}\n",
            "{\"type\":\"user\",\"uuid\":\"u_1\",\"message\":{\"role\":\"user\",\"content\":\"read foo\"}}\n",
            "{\"type\":\"assistant\",\"uuid\":\"a_1\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"tool_use\",\"id\":\"tu_1\",\"name\":\"Read\",\"input\":{\"file_path\":\"foo.rs\"}}]}}\n",
            "{\"type\":\"user\",\"uuid\":\"u_tr\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"tu_1\",\"content\":\"fn main() {}\",\"is_error\":false}]}}\n"
        ),
    )
    .unwrap();
    let sub_dir = tmp.join("sess_abc").join("subagents");
    fs::create_dir_all(&sub_dir).unwrap();
    fs::write(
        sub_dir.join("agent-sub1.jsonl"),
        "{\"type\":\"assistant\",\"uuid\":\"sa_1\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"subagent note\"}]}}\n",
    )
    .unwrap();
    let hist = parse_claude_history_items(&main_log, "sess_abc").unwrap();
    // isMeta skipped; tool_result paired onto tool_use; subagent item loaded
    assert!(
        !hist
            .iter()
            .any(|i| matches!(&i.payload, ItemPayload::User { text, .. } if text == "system meta")),
        "isMeta user entry must be skipped"
    );
    let paired_tool = hist
        .iter()
        .find(|i| matches!(i.payload, ItemPayload::Tool { .. }))
        .expect("paired tool item");
    if let ItemPayload::Tool { output, .. } = &paired_tool.payload {
        assert!(
            output
                .as_ref()
                .map(|o| o.text.as_str())
                .unwrap_or("")
                .contains("fn main()")
        );
    }
    assert!(
        hist.iter()
            .any(|i| i.agent.as_deref() == Some("agent-sub1")),
        "subagent jsonl items must be included"
    );

    // 5. Live ClaudeSession: Native mode omits --permission-mode, --forward-subagent-text passed,
    //    fork/rewind unsupported, AllowTurn constrained, NativeQueue + cancel_async_message + Steer priority=now
    let spawner = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "type": "control_request", "request": { "subtype": "initialize" } }),
        },
        FixtureStep::Out {
            line: json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": "$last_id",
                    "response": {
                        "models": [
                            { "value": "claude-sonnet-4-6", "displayName": "Claude Sonnet 4.6" }
                        ]
                    }
                }
            }),
        },
        FixtureStep::In {
            expect: json!({ "type": "user", "message": { "role": "user", "content": "start work" } }),
        },
        // control_request with ONLY unsafe setMode: acceptEdits suggestion under Ask mode
        FixtureStep::Out {
            line: json!({
                "type": "control_request",
                "request_id": "cr_ask_1",
                "request": {
                    "subtype": "can_use_tool",
                    "tool_name": "Bash",
                    "input": { "command": "ls" },
                    "permission_suggestions": [
                        { "type": "setMode", "mode": "acceptEdits", "destination": "session" }
                    ]
                }
            }),
        },
        // Answering AllowTurn under Ask MUST NOT echo setMode: acceptEdits!
        FixtureStep::In {
            expect: json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": "cr_ask_1",
                    "response": { "behavior": "allow" }
                }
            }),
        },
        // NativeQueue sends priority="later", Steer sends priority="now", cancel sends cancel_async_message
        FixtureStep::In {
            expect: json!({ "type": "user", "priority": "later" }),
        },
        FixtureStep::In {
            expect: json!({ "type": "control_request", "request": { "subtype": "cancel_async_message" } }),
        },
        FixtureStep::Out {
            line: json!({ "type": "control_response", "response": { "subtype": "success", "request_id": "$last_id", "response": {} } }),
        },
        FixtureStep::In {
            expect: json!({ "type": "user", "priority": "now" }),
        },
        FixtureStep::In {
            expect: json!({ "type": "control_request", "request": { "subtype": "apply_flag_settings", "settings": { "effortLevel": "high" } } }),
        },
        FixtureStep::Out {
            line: json!({ "type": "control_response", "response": { "subtype": "success", "request_id": "$last_id", "response": {} } }),
        },
        FixtureStep::Out {
            line: json!({ "type": "result", "subtype": "success", "is_error": false }),
        },
    ]);

    let adapter = ClaudeAdapter::with_spawner(
        spawner.clone(),
        tmp.join("claude-projects"),
        Some("/fake/claude".into()),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("ask".into()),
                    ..Default::default()
                },
            },
            tx,
        )
        .await
        .unwrap();

    // Verify --forward-subagent-text was passed
    let spawn_args = &spawner.captured_spawns()[0].args;
    assert!(spawn_args.iter().any(|a| a == "--forward-subagent-text"));

    // fork & rewind MUST NOT fake UUIDs or report InPlace
    assert!(matches!(
        sess.fork(None).await,
        Err(AdapterError::Unsupported(_))
    ));
    assert_eq!(
        sess.rewind_conversation(&TurnRef {
            turn_id: "t1".into()
        })
        .await
        .unwrap(),
        RewindOutcome::Unsupported
    );

    // Dynamic models harvested from initialize
    let models = adapter.models(&tmp).await.unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "claude-sonnet-4-6");

    sess.send(
        UserInput {
            text: "start work".into(),
            ..Default::default()
        },
        SendMode::New,
    )
    .await
    .unwrap();

    let evs = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let (app_id, options) = evs
        .iter()
        .find_map(|e| match e {
            AdapterEvent::ApprovalRequested {
                approval_id,
                options,
                ..
            } => Some((approval_id.clone(), options.clone())),
            _ => None,
        })
        .expect("approval requested");
    assert!(
        !options.contains(&ApprovalOption::AllowTurn),
        "unsafe setMode suggestion under Ask must NOT advertise AllowTurn"
    );

    // Even if AllowTurn is forcibly passed, it must not echo updatedPermissions with acceptEdits
    sess.answer_approval(
        &app_id,
        ApprovalDecision {
            decision: ApprovalOption::AllowTurn,
            note: None,
        },
    )
    .await
    .unwrap();

    let q_ref = sess
        .send(
            UserInput {
                text: "queued later".into(),
                ..Default::default()
            },
            SendMode::NativeQueue,
        )
        .await
        .unwrap();
    sess.remove_native_queued(&q_ref.turn_id).await.unwrap();

    sess.send(
        UserInput {
            text: "steer now".into(),
            ..Default::default()
        },
        SendMode::Steer,
    )
    .await
    .unwrap();

    sess.set_config(ConfigPatch {
        effort: Some("high".into()),
        ..Default::default()
    })
    .await
    .unwrap();

    let _ = sess.close().await;

    // Also verify Native mode omits `--permission-mode`
    let spawner_native = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "type": "control_request", "request": { "subtype": "initialize" } }),
        },
        FixtureStep::Out {
            line: json!({ "type": "control_response", "response": { "subtype": "success", "request_id": "$last_id", "response": {} } }),
        },
    ]);
    let adapter_native = ClaudeAdapter::with_spawner(
        spawner_native.clone(),
        tmp.join("claude-projects"),
        Some("/fake/claude".into()),
    );
    let (tx_n, _rx_n) = mpsc::unbounded_channel();
    let s_native = adapter_native
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("native".into()),
                    ..Default::default()
                },
            },
            tx_n,
        )
        .await
        .unwrap();
    assert!(
        !spawner_native.captured_spawns()[0]
            .args
            .iter()
            .any(|a| a == "--permission-mode"),
        "Native mode must not pass --permission-mode"
    );
    let _ = s_native.close().await;
    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------------------
// P1-16, P2-05, P3-04: Codex contract fixes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn p1_16_p3_04_codex_modes_scope_turn_elicitation_multiturn_rollback_terminate_timeout_and_backoff()
 {
    // 1. Exponential crash backoff: 1s, 2s, 4s, 8s, 16s, 30s (capped)
    assert_eq!(codex_backoff_duration(1), Duration::from_secs(1));
    assert_eq!(codex_backoff_duration(2), Duration::from_secs(2));
    assert_eq!(codex_backoff_duration(3), Duration::from_secs(4));
    assert_eq!(codex_backoff_duration(4), Duration::from_secs(8));
    assert_eq!(codex_backoff_duration(5), Duration::from_secs(16));
    assert_eq!(codex_backoff_duration(6), Duration::from_secs(30));
    assert_eq!(codex_backoff_duration(10), Duration::from_secs(30));

    // 2. Rollout item.id alignment with managed item.id (P2-05)
    let rollout_items = parse_codex_rollout_entries(
        &[json!({
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "call_native_42",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"ls\"}"
            }
        })],
        "thr_align",
    );
    assert_eq!(rollout_items.len(), 1);
    assert_eq!(rollout_items[0].id, "call_native_42");

    // 3. Full live Codex protocol verification
    let tmp = make_temp_dir("codex-s3");
    let spawner = FakeProcessSpawner::from_steps(vec![
        // clientInfo.name MUST be "rd_agent_hub" (underscore, P3-04)
        FixtureStep::In {
            expect: json!({
                "method": "initialize",
                "params": { "clientInfo": { "name": "rd_agent_hub" } }
            }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": { "server": "codex" } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "initialized" }),
        },
        // `ask` mode MUST map to approvalPolicy="on-request", sandbox="read-only"
        FixtureStep::In {
            expect: json!({
                "method": "thread/start",
                "params": {
                    "approvalPolicy": "on-request",
                    "sandbox": "read-only"
                }
            }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": { "thread": { "id": "thr_s3" } } }),
        },
        // Turn 1 in `ask` mode -> sandboxPolicy.type == "readOnly"
        FixtureStep::In {
            expect: json!({
                "method": "turn/start",
                "params": {
                    "threadId": "thr_s3",
                    "sandboxPolicy": { "type": "readOnly" }
                }
            }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": { "turn": { "id": "turn_1" } } }),
        },
        FixtureStep::Out {
            line: json!({ "method": "turn/started", "params": { "threadId": "thr_s3", "turn": { "id": "turn_1" } } }),
        },
        // permissions/requestApproval -> AllowTurn MUST respond with scope: "turn"
        FixtureStep::Out {
            line: json!({
                "id": 701,
                "method": "item/permissions/requestApproval",
                "params": {
                    "threadId": "thr_s3",
                    "turnId": "turn_1",
                    "itemId": "perm_1",
                    "reason": "Need write permission",
                    "permissions": { "fileSystem": { "write": ["/tmp"] } }
                }
            }),
        },
        FixtureStep::In {
            expect: json!({
                "id": 701,
                "result": {
                    "scope": "turn",
                    "permissions": { "fileSystem": { "write": ["/tmp"] } }
                }
            }),
        },
        // mcpServer/elicitation/request -> QuestionAsked + { action: "accept", content: {...} }
        FixtureStep::Out {
            line: json!({
                "id": 702,
                "method": "mcpServer/elicitation/request",
                "params": {
                    "threadId": "thr_s3",
                    "turnId": "turn_1",
                    "serverName": "demo-mcp",
                    "message": "Select target env",
                    "requestedSchema": {
                        "type": "object",
                        "properties": {
                            "env": { "type": "string", "enum": ["staging", "prod"] }
                        }
                    }
                }
            }),
        },
        FixtureStep::In {
            expect: json!({
                "id": 702,
                "result": {
                    "action": "accept",
                    "content": { "env": "staging" }
                }
            }),
        },
        FixtureStep::Out {
            line: json!({ "method": "turn/completed", "params": { "threadId": "thr_s3", "turn": { "id": "turn_1", "status": "completed" } } }),
        },
        // Switch to Plan mode + model -> turn/start MUST include collaborationMode.mode == "plan"
        FixtureStep::In {
            expect: json!({
                "method": "turn/start",
                "params": {
                    "threadId": "thr_s3",
                    "sandboxPolicy": { "type": "readOnly" },
                    "collaborationMode": {
                        "mode": "plan",
                        "settings": { "model": "gpt-5.4" }
                    }
                }
            }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": { "turn": { "id": "turn_2" } } }),
        },
        FixtureStep::Out {
            line: json!({ "method": "turn/started", "params": { "threadId": "thr_s3", "turn": { "id": "turn_2" } } }),
        },
        FixtureStep::Out {
            line: json!({ "method": "turn/completed", "params": { "threadId": "thr_s3", "turn": { "id": "turn_2", "status": "completed" } } }),
        },
        // Multi-turn rewind to turn_1: thread/revert unsupported -> thread/rollback with numTurns: 2!
        FixtureStep::In {
            expect: json!({ "method": "thread/revert", "params": { "threadId": "thr_s3", "beforeTurnId": "turn_1" } }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "error": { "code": -32601, "message": "method not found" } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "thread/rollback", "params": { "threadId": "thr_s3", "numTurns": 2 } }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": {} }),
        },
        // stop_background MUST call thread/backgroundTerminals/terminate with processId
        FixtureStep::In {
            expect: json!({
                "method": "thread/backgroundTerminals/terminate",
                "params": { "threadId": "thr_s3", "processId": "proc_9" }
            }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": {} }),
        },
        // Turn 3 + stuck interrupt -> 80ms timeout emits NoticeCode::InterruptTimeout
        FixtureStep::In {
            expect: json!({ "method": "turn/start" }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": { "turn": { "id": "turn_3" } } }),
        },
        FixtureStep::Out {
            line: json!({ "method": "turn/started", "params": { "threadId": "thr_s3", "turn": { "id": "turn_3" } } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "turn/interrupt", "params": { "threadId": "thr_s3", "turnId": "turn_3" } }),
        },
        FixtureStep::Out {
            line: json!({ "id": "$last_id", "result": {} }),
        },
        // Keep process alive so watchdog fires before EOF
        FixtureStep::SleepMs { ms: 400 },
    ]);

    let adapter =
        CodexAdapter::with_spawner(spawner, tmp.join("codex-home"), Some("/fake/codex".into()))
            .with_interrupt_timeout(Duration::from_millis(80));

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("ask".into()),
                    model: Some("gpt-5.4".into()),
                    ..Default::default()
                },
            },
            tx,
        )
        .await
        .unwrap();

    // Turn 1
    sess.send(
        UserInput {
            text: "turn 1".into(),
            ..Default::default()
        },
        SendMode::New,
    )
    .await
    .unwrap();

    let evs1 = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let app_id = evs1
        .iter()
        .find_map(|e| match e {
            AdapterEvent::ApprovalRequested { approval_id, .. } => Some(approval_id.clone()),
            _ => None,
        })
        .expect("permissions approval");
    sess.answer_approval(
        &app_id,
        ApprovalDecision {
            decision: ApprovalOption::AllowTurn,
            note: None,
        },
    )
    .await
    .unwrap();

    // Elicitation MUST arrive as QuestionAsked, NOT ApprovalRequested
    let evs_q = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::QuestionAsked { .. })
    })
    .await;
    let q_id = evs_q
        .iter()
        .find_map(|e| match e {
            AdapterEvent::QuestionAsked { question_id, .. } => Some(question_id.clone()),
            _ => None,
        })
        .expect("mcp elicitation as QuestionAsked");
    let mut answers = BTreeMap::new();
    answers.insert(
        "env".to_string(),
        QuestionAnswer {
            options: vec!["staging".into()],
            other: None,
        },
    );
    sess.answer_question(&q_id, QuestionAnswers { answers })
        .await
        .unwrap();

    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;

    // Switch to Plan mode and run Turn 2
    sess.set_config(ConfigPatch {
        mode: Some("plan".into()),
        ..Default::default()
    })
    .await
    .unwrap();
    sess.send(
        UserInput {
            text: "plan something".into(),
            ..Default::default()
        },
        SendMode::New,
    )
    .await
    .unwrap();
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;

    // Multi-turn rollback to turn_1 (numTurns: 2)
    let rew = sess
        .rewind_conversation(&TurnRef {
            turn_id: "turn_1".into(),
        })
        .await
        .unwrap();
    assert_eq!(rew, RewindOutcome::InPlace);

    // stop_background calls terminate
    sess.stop_background("proc_9").await.unwrap();

    // Turn 3 + interrupt watchdog
    sess.send(
        UserInput {
            text: "hang".into(),
            ..Default::default()
        },
        SendMode::New,
    )
    .await
    .unwrap();
    let _ = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::TurnStarted { .. })
    })
    .await;
    sess.interrupt().await.unwrap();

    let timeout_evs = collect_events_until(&mut rx, Duration::from_secs(2), |e| {
        matches!(
            e,
            AdapterEvent::TurnCompleted {
                status: TurnStatus::Interrupted,
                ..
            }
        )
    })
    .await;
    assert!(timeout_evs.iter().any(|e| matches!(
        e,
        AdapterEvent::Notice {
            code: NoticeCode::InterruptTimeout,
            ..
        }
    )));

    let _ = sess.close().await;
    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------------------
// P1-17, P2-05, P2-07: Agy config merge + resume->load fallback + on-demand + tailer + downgrade cache
// ---------------------------------------------------------------------------

#[tokio::test]
async fn p1_17_p2_05_p2_07_agy_config_merge_resume_fallback_incremental_tail_and_downgrade_cache() {
    let tmp = make_temp_dir("agy-s3");
    let spawner = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "method": "initialize" }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": { "protocolVersion": 1 } }),
        },
        // 1. list_sessions() starts daemon on demand!
        FixtureStep::In {
            expect: json!({ "method": "session/list" }),
        },
        FixtureStep::Out {
            line: json!({
                "jsonrpc": "2.0",
                "id": "$last_id",
                "result": {
                    "sessions": [
                        { "sessionId": "agy_existing", "cwd": tmp.to_string_lossy(), "title": "Existing Agy" }
                    ]
                }
            }),
        },
        // 2. read_history() via session/load replay
        FixtureStep::In {
            expect: json!({ "method": "session/load", "params": { "sessionId": "agy_existing" } }),
        },
        FixtureStep::Out {
            line: json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "agy_existing",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "replayed history" }
                    }
                }
            }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        // 3. open(native_id) tries session/resume -> fails -> falls back to session/load!
        FixtureStep::In {
            expect: json!({ "method": "session/resume", "params": { "sessionId": "agy_existing" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "error": { "code": -32601, "message": "resume unsupported" } }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/load", "params": { "sessionId": "agy_existing" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/set_mode", "params": { "sessionId": "agy_existing" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/set_config_option", "params": { "sessionId": "agy_existing", "configId": "model", "value": "gemini-3-pro" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/set_config_option", "params": { "sessionId": "agy_existing", "configId": "thought_level", "value": "high" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
        // current_mode_update MUST preserve model & effort!
        FixtureStep::Out {
            line: json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "agy_existing",
                    "update": { "sessionUpdate": "current_mode_update", "currentModeId": "plan" }
                }
            }),
        },
        FixtureStep::In {
            expect: json!({ "method": "session/close", "params": { "sessionId": "agy_existing" } }),
        },
        FixtureStep::Out {
            line: json!({ "jsonrpc": "2.0", "id": "$last_id", "result": {} }),
        },
    ]);

    let adapter = AgyAdapter::with_spawner(spawner, tmp.join("agy-home"), Some("/fake/agy".into()));

    // list_sessions starts daemon on demand
    let page = adapter.list_sessions(ListQuery::default()).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].native_id, "agy_existing");

    // read_history replays via session/load
    let hist = adapter
        .read_history(
            "agy_existing",
            PageReq {
                before: None,
                limit: 50,
            },
        )
        .await
        .unwrap();
    assert!(hist.items.iter().any(|i| matches!(
        &i.payload,
        ItemPayload::Assistant { text } if text.contains("replayed history")
    )));

    // open(native_id) falls back from session/resume to session/load & preserves model/effort on mode update
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sess = adapter
        .open(
            OpenSpec {
                cwd: tmp.clone(),
                native_id: Some("agy_existing".into()),
                fork: false,
                title: None,
                config: ConfigPatch {
                    model: Some("gemini-3-pro".into()),
                    effort: Some("high".into()),
                    mode: Some("ask".into()),
                    fast: None,
                },
            },
            tx,
        )
        .await
        .unwrap();

    let evs = collect_events_until(&mut rx, Duration::from_secs(3), |e| {
        matches!(e, AdapterEvent::ConfigChanged { .. })
    })
    .await;
    let cfg = evs
        .iter()
        .find_map(|e| match e {
            AdapterEvent::ConfigChanged { config } => Some(config.clone()),
            _ => None,
        })
        .expect("expected ConfigChanged from current_mode_update");
    assert_eq!(cfg.mode, "plan");
    assert_eq!(cfg.norm, NormMode::Plan);
    assert_eq!(
        cfg.model.as_deref(),
        Some("gemini-3-pro"),
        "current_mode_update must preserve model"
    );
    assert_eq!(
        cfg.effort.as_deref(),
        Some("high"),
        "current_mode_update must preserve effort"
    );
    let _ = sess.close().await;

    // IncrementalJsonlCursor (P2-05) + bounded line cap (P2-07)
    let log_path = tmp.join("tail.jsonl");
    fs::write(&log_path, "{\"n\":1}\n").unwrap();
    let mut cursor = IncrementalJsonlCursor::new(log_path.clone());
    let (v1, reset1) = cursor.poll_new_values().unwrap();
    assert_eq!(v1.len(), 1);
    assert!(!reset1);
    // Re-read with no append -> 0 values
    let (v_empty, _) = cursor.poll_new_values().unwrap();
    assert!(v_empty.is_empty());
    // Append new line -> reads ONLY the appended line
    {
        let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
        writeln!(f, "{{\"n\":2}}").unwrap();
    }
    let (v2, reset2) = cursor.poll_new_values().unwrap();
    assert_eq!(v2.len(), 1);
    assert_eq!(v2[0]["n"], 2);
    assert!(!reset2);
    // Truncate & rewrite -> reset=true
    fs::write(&log_path, "{\"n\":99}\n").unwrap();
    let (v3, reset3) = cursor.poll_new_values().unwrap();
    assert!(reset3);
    assert_eq!(v3[0]["n"], 99);

    // Oversized line (> MAX_LINE_BYTES) skipped cleanly without OOM
    let big_path = tmp.join("oversized.jsonl");
    let big_payload = "x".repeat(hub_adapters::line_reader::MAX_LINE_BYTES + 128);
    fs::write(
        &big_path,
        format!("{{\"ok\":1}}\n{{\"huge\":\"{big_payload}\"}}\n{{\"ok\":2}}\n"),
    )
    .unwrap();
    let bounded = read_jsonl_or_zstd(&big_path).unwrap();
    assert_eq!(bounded.len(), 2);
    assert_eq!(bounded[0]["ok"], 1);
    assert_eq!(bounded[1]["ok"], 2);

    // CapabilityDowngradeCache (P2-07)
    let cache = CapabilityDowngradeCache::new();
    cache.record_downgrade(HarnessId::Agy, "1.5.0", "fork");
    cache.record_downgrade(HarnessId::Agy, "1.5.0", "steer");
    let mut caps = Capabilities {
        fork: true,
        steer: true,
        ..Capabilities::default()
    };
    cache.apply_to_capabilities(HarnessId::Agy, "1.5.0", &mut caps);
    assert!(!caps.fork);
    assert!(!caps.steer);
    // Version bump clears stale downgrades
    let mut caps_new = Capabilities {
        fork: true,
        steer: true,
        ..Capabilities::default()
    };
    cache.apply_to_capabilities(HarnessId::Agy, "1.6.0", &mut caps_new);
    assert!(caps_new.fork);
    assert!(caps_new.steer);

    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn claude_failed_turn_says_why_and_recognises_an_expired_login() {
    for (frame, code, text) in [
        (
            json!({ "type": "result", "subtype": "success", "is_error": true,
                "result": "Failed to authenticate: OAuth session expired and could not be refreshed" }),
            "HARNESS_NOT_LOGGED_IN",
            "OAuth session expired",
        ),
        (
            json!({ "type": "result", "subtype": "error_during_execution", "is_error": true,
                "errors": ["API Error: 529 overloaded"] }),
            "HARNESS_PROTOCOL_ERROR",
            "529",
        ),
    ] {
        let tmp = make_temp_dir("claude-fail");
        let spawner = FakeProcessSpawner::from_steps(vec![
            FixtureStep::In {
                expect: json!({ "type": "control_request", "request": { "subtype": "initialize" } }),
            },
            FixtureStep::Out {
                line: json!({ "type": "control_response", "response": { "subtype": "success", "request_id": "$last_id", "response": {} } }),
            },
            FixtureStep::In {
                expect: json!({ "type": "user" }),
            },
            FixtureStep::Out { line: frame },
        ]);
        let adapter = ClaudeAdapter::with_spawner(
            spawner.clone(),
            tmp.join("claude-projects"),
            Some("/fake/claude".into()),
        );
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sess = adapter
            .open(
                OpenSpec {
                    cwd: tmp.clone(),
                    native_id: None,
                    fork: false,
                    title: None,
                    config: ConfigPatch::default(),
                },
                tx,
            )
            .await
            .unwrap();
        sess.send(
            UserInput {
                text: "hi".into(),
                ..Default::default()
            },
            SendMode::New,
        )
        .await
        .unwrap();
        let (mut seen_code, mut seen_text, mut status) = (None, String::new(), None);
        while status.is_none() {
            match tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the turn ends")
                .expect("events")
            {
                AdapterEvent::Notice { data: Some(d), .. } => {
                    seen_code = d["code"].as_str().map(str::to_string);
                    seen_text = d["message"].as_str().unwrap_or("").to_string();
                }
                AdapterEvent::TurnCompleted { status: s, .. } => status = Some(s),
                _ => {}
            }
        }
        assert_eq!(seen_code.as_deref(), Some(code));
        assert!(seen_text.contains(text));
        assert_eq!(status, Some(TurnStatus::Failed));
        let _ = fs::remove_dir_all(&tmp);
    }
}
