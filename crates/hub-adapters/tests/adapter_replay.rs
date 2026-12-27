use hub_adapters::agy::AgyAdapter;
use hub_adapters::claude::ClaudeAdapter;
use hub_adapters::codex::CodexAdapter;
use hub_adapters::common::{encode_claude_project_slug, encode_dash_cwd_dir};
use hub_adapters::dsh::{DshAdapter, parse_dsh_presets_from_dump};
use hub_adapters::pi::PiAdapter;
use hub_adapters::testing::fake_proc::{FakeProcessSpawner, FixtureStep};
use hub_adapters::{
    AdapterError, AdapterEvent, ApprovalDecision, ConfigPatch, HarnessAdapter, ListQuery, LoginEnv,
    OpenSpec, PageReq, QuestionAnswers, SendMode, UserInput,
};
use hub_proto::{
    ApprovalKind, ApprovalOption, HarnessId, HarnessState, ItemPayload, NormMode, NoticeCode,
    QuestionAnswer, QuotaState, RewindCap, ToolCategory, TurnStatus,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;
use ulid::Ulid;

struct TempDir(PathBuf);
impl TempDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!("rdhub-m3-{prefix}-{}", Ulid::new()));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

async fn recv_until<F>(
    rx: &mut mpsc::UnboundedReceiver<AdapterEvent>,
    collected: &mut Vec<AdapterEvent>,
    mut pred: F,
) -> AdapterEvent
where
    F: FnMut(&AdapterEvent) -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let ev = tokio::time::timeout(rem, rx.recv())
            .await
            .expect("timed out waiting for adapter event")
            .expect("adapter event channel closed early");
        let matched = pred(&ev);
        collected.push(ev.clone());
        if matched {
            return ev;
        }
    }
}

#[tokio::test]
async fn codex_adapter_fixture_replay_end_to_end() {
    let spawner = FakeProcessSpawner::from_fixture_file(&fixture_path("codex_session.ndjson"))
        .expect("parse codex fixture");
    let adapter = CodexAdapter::with_spawner(spawner.clone(), PathBuf::from("/fake/codex"), None);

    let probe = adapter.probe(&LoginEnv::default()).await;
    assert_eq!(probe.id, HarnessId::Codex);
    assert_eq!(probe.state, HarnessState::Ready);
    assert!(probe.caps.steer && probe.caps.quota_windows && probe.caps.spectate);

    // On-demand quota starts the app-server daemon automatically and reads live rate limits (P1-16)
    let pre_q = adapter.quota().await.unwrap();
    assert_eq!(pre_q.quota.state, QuotaState::Ok);
    assert_eq!(pre_q.quota.plan.as_deref(), Some("Plus"));
    assert_eq!(spawner.captured_spawns().len(), 1);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: PathBuf::from("/workspace/demo"),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("auto_edit".into()),
                    ..ConfigPatch::default()
                },
            },
            tx,
        )
        .await
        .unwrap();
    assert_eq!(sess.native_id(), "thr_fixture_01");

    let tref = sess
        .send(
            UserInput {
                text: "Run tests and fix lib.rs".into(),
                ..UserInput::default()
            },
            SendMode::New,
        )
        .await
        .unwrap();
    assert_eq!(tref.turn_id, "turn_cdx_01");

    let mut events = Vec::new();
    let apr_ev = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let approval_id = match apr_ev {
        AdapterEvent::ApprovalRequested {
            approval_id, akind, ..
        } => {
            assert_eq!(akind, ApprovalKind::Command);
            approval_id
        }
        _ => unreachable!(),
    };
    sess.answer_approval(
        &approval_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    let q_ev = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::QuestionAsked { .. })
    })
    .await;
    let question_id = match q_ev {
        AdapterEvent::QuestionAsked {
            question_id,
            questions,
            ..
        } => {
            assert_eq!(questions.len(), 1);
            assert_eq!(questions[0].id, "target");
            question_id
        }
        _ => unreachable!(),
    };
    let mut ans_map = BTreeMap::new();
    ans_map.insert(
        "target".to_string(),
        QuestionAnswer {
            options: vec!["debug".to_string()],
            other: None,
        },
    );
    sess.answer_question(&question_id, QuestionAnswers { answers: ans_map })
        .await
        .unwrap();

    let done = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(matches!(
        done,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Completed,
            ..
        }
    ));

    // Verify normalized stream contents
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemDelta { text, .. } if text == "All checks "
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Tool { category: ToolCategory::Command, .. })
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Change { ref path, added: 1, removed: 1, .. } if path == "src/lib.rs")
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item } if matches!(item.payload, ItemPayload::Todo { .. })
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::UsageUpdated { usage } if usage.context_used == 3200
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::QuotaUpdated { quota } if quota.windows.len() == 2
    )));

    // Live quota & models RPCs on active daemon
    let live_q = adapter.quota().await.unwrap();
    assert_eq!(live_q.quota.state, QuotaState::Ok);
    assert_eq!(live_q.quota.plan.as_deref(), Some("Plus"));

    let models = adapter.models(Path::new("/workspace/demo")).await.unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "gpt-5.4");

    sess.close().await.unwrap();
}

#[tokio::test]
async fn claude_adapter_fixture_replay_end_to_end() {
    let spawner = FakeProcessSpawner::from_fixture_file(&fixture_path("claude_session.ndjson"))
        .expect("parse claude fixture");
    let adapter = ClaudeAdapter::with_spawner(spawner.clone(), PathBuf::from("/fake/claude"), None);

    let probe = adapter.probe(&LoginEnv::default()).await;
    assert_eq!(probe.id, HarnessId::Claude);
    assert_eq!(probe.state, HarnessState::Ready);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: PathBuf::from("/workspace/demo"),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("auto_edit".into()),
                    ..ConfigPatch::default()
                },
            },
            tx,
        )
        .await
        .unwrap();

    // Verify exact CLI flags including --permission-prompt-tool stdio & mapped acceptEdits
    let spawns = spawner.captured_spawns();
    assert_eq!(spawns.len(), 1);
    assert!(
        spawns[0]
            .args
            .contains(&"--permission-prompt-tool".to_string())
    );
    assert!(spawns[0].args.contains(&"stdio".to_string()));
    assert!(spawns[0].args.contains(&"acceptEdits".to_string()));

    let mut events = Vec::new();
    recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::EnvChanged { .. })
    })
    .await;

    let _tref = sess
        .send(
            UserInput {
                text: "Refactor handler".into(),
                ..UserInput::default()
            },
            SendMode::New,
        )
        .await
        .unwrap();

    // 1. Bash approval
    let apr1 = recv_until(&mut rx, &mut events, |e| {
        matches!(
            e,
            AdapterEvent::ApprovalRequested {
                akind: ApprovalKind::Command,
                ..
            }
        )
    })
    .await;
    let apr1_id = match apr1 {
        AdapterEvent::ApprovalRequested { approval_id, .. } => approval_id,
        _ => unreachable!(),
    };
    sess.answer_approval(
        &apr1_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    // 2. AskUserQuestion
    let q_ev = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::QuestionAsked { .. })
    })
    .await;
    let q_id = match q_ev {
        AdapterEvent::QuestionAsked { question_id, .. } => question_id,
        _ => unreachable!(),
    };
    let mut answers = BTreeMap::new();
    answers.insert(
        "scope".to_string(),
        QuestionAnswer {
            options: vec!["Yes".to_string()],
            other: None,
        },
    );
    sess.answer_question(&q_id, QuestionAnswers { answers })
        .await
        .unwrap();

    // 3. ExitPlanMode -> Plan item + Plan approval
    let plan_apr = recv_until(&mut rx, &mut events, |e| {
        matches!(
            e,
            AdapterEvent::ApprovalRequested {
                akind: ApprovalKind::Plan,
                ..
            }
        )
    })
    .await;
    let plan_apr_id = match plan_apr {
        AdapterEvent::ApprovalRequested { approval_id, .. } => approval_id,
        _ => unreachable!(),
    };
    sess.answer_approval(
        &plan_apr_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    let done = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(matches!(
        done,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Completed,
            ..
        }
    ));

    // Verify Plan, Todo, Streaming text, Usage, and Quota events
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item } if matches!(item.payload, ItemPayload::Plan { .. })
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item } if matches!(item.payload, ItemPayload::Todo { .. })
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Assistant { ref text } if text == "Refactor complete.")
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::UsageUpdated { usage } if usage.cost_usd == Some(0.042)
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::QuotaUpdated { quota } if (quota.windows[0].used_percent - 72.0).abs() < 0.1
    )));

    // Runtime permission mode switch
    let applied = sess
        .set_config(ConfigPatch {
            mode: Some("plan".into()),
            ..ConfigPatch::default()
        })
        .await
        .unwrap();
    assert_eq!(applied.config.mode, "plan");
    assert_eq!(applied.config.norm, NormMode::Plan);

    sess.close().await.unwrap();
}

#[tokio::test]
async fn pi_adapter_fixture_replay_end_to_end() {
    let spawner = FakeProcessSpawner::from_fixture_file(&fixture_path("pi_session.ndjson"))
        .expect("parse pi fixture");
    let adapter = PiAdapter::with_spawner(spawner.clone(), PathBuf::from("/fake/pi"), None);

    let probe = adapter.probe(&LoginEnv::default()).await;
    assert_eq!(probe.id, HarnessId::Pi);
    assert!(probe.caps.modes.is_empty());
    assert_eq!(probe.caps.rewind_conversation, RewindCap::Fork);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: PathBuf::from("/workspace/demo"),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch::default(),
            },
            tx,
        )
        .await
        .unwrap();
    assert_eq!(sess.native_id(), "pi_fix_01");

    let _tref = sess
        .send(
            UserInput {
                text: "Format and edit main.rs".into(),
                ..UserInput::default()
            },
            SendMode::New,
        )
        .await
        .unwrap();

    let mut events = Vec::new();
    // Extension confirm -> ApprovalRequested
    let apr = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let apr_id = match apr {
        AdapterEvent::ApprovalRequested { approval_id, .. } => approval_id,
        _ => unreachable!(),
    };
    sess.answer_approval(
        &apr_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    // Extension select -> QuestionAsked
    let q = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::QuestionAsked { .. })
    })
    .await;
    let q_id = match q {
        AdapterEvent::QuestionAsked { question_id, .. } => question_id,
        _ => unreachable!(),
    };
    let mut answers = BTreeMap::new();
    answers.insert(
        "value".to_string(),
        QuestionAnswer {
            options: vec!["lib".to_string()],
            other: None,
        },
    );
    sess.answer_question(&q_id, QuestionAnswers { answers })
        .await
        .unwrap();

    recv_until(&mut rx, &mut events, |e| {
        matches!(
            e,
            AdapterEvent::TurnCompleted {
                status: TurnStatus::Completed,
                ..
            }
        )
    })
    .await;

    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Change { ref path, .. } if path == "src/main.rs")
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Assistant { ref text } if text == "Updated src/main.rs.")
    )));

    // Thinking level update & fork
    let applied = sess
        .set_config(ConfigPatch {
            effort: Some("high".into()),
            ..ConfigPatch::default()
        })
        .await
        .unwrap();
    assert_eq!(applied.config.effort.as_deref(), Some("high"));

    let forked = sess.fork(None).await.unwrap();
    assert_eq!(forked.native_id, "pi_fix_01_fork");

    sess.close().await.unwrap();
}

#[tokio::test]
async fn agy_adapter_fixture_replay_end_to_end() {
    let tmp = TempDir::new("agy-pres");
    fs::write(tmp.path().join("busy_desktop_sess.lock"), "12345").unwrap();
    // The CLI leaves lock files behind: only a lock that is held marks a live session.
    fs::write(tmp.path().join("stale_sess.lock"), "").unwrap();
    let held = fs::File::open(tmp.path().join("busy_desktop_sess.lock")).unwrap();
    held.lock().unwrap();

    let spawner = FakeProcessSpawner::from_fixture_file(&fixture_path("agy_session.ndjson"))
        .expect("parse agy fixture");
    let adapter = AgyAdapter::with_spawner(
        spawner.clone(),
        PathBuf::from("/fake/agy"),
        Some(tmp.path().to_path_buf()),
    );

    let probe = adapter.probe(&LoginEnv::default()).await;
    assert_eq!(probe.id, HarnessId::Agy);
    assert!(probe.caps.spectate);
    assert!(!probe.caps.modes.iter().any(|m| m.norm == NormMode::Full));

    // Presence lock detection & busy refusal
    let ext = adapter.external_activity().await.unwrap();
    assert_eq!(ext.len(), 1);
    assert_eq!(ext[0].native_id, "busy_desktop_sess");

    let (tx_busy, _rx_busy) = mpsc::unbounded_channel();
    let err = adapter
        .open(
            OpenSpec {
                cwd: PathBuf::from("/workspace/demo"),
                native_id: Some("busy_desktop_sess".into()),
                fork: false,
                title: None,
                config: ConfigPatch::default(),
            },
            tx_busy,
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(err, AdapterError::SessionBusyElsewhere));

    // Spectate reads the brain transcript; there is none for an unknown conversation.
    let (tx_sp, _rx_sp) = mpsc::unbounded_channel();
    assert!(matches!(
        adapter.spectate("any", tx_sp).await,
        Err(AdapterError::NotFound(_))
    ));

    // Normal ACP session flow
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd: PathBuf::from("/workspace/demo"),
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("auto_edit".into()),
                    ..ConfigPatch::default()
                },
            },
            tx,
        )
        .await
        .unwrap();
    assert_eq!(sess.native_id(), "agy_fix_01");

    let spawns = spawner.captured_spawns();
    assert_eq!(spawns[0].args, vec!["acp", "--stdio"]);

    let _tref = sess
        .send(
            UserInput {
                text: "Edit app.rs".into(),
                ..UserInput::default()
            },
            SendMode::New,
        )
        .await
        .unwrap();

    let mut events = Vec::new();
    let apr = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let apr_id = match apr {
        AdapterEvent::ApprovalRequested { approval_id, .. } => approval_id,
        _ => unreachable!(),
    };
    sess.answer_approval(
        &apr_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    recv_until(&mut rx, &mut events, |e| {
        matches!(
            e,
            AdapterEvent::TurnCompleted {
                status: TurnStatus::Completed,
                ..
            }
        )
    })
    .await;

    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item } if matches!(item.payload, ItemPayload::Todo { .. })
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Change { ref path, .. } if path == "src/app.rs")
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Assistant { ref text } if text == "Done editing.")
    )));

    // Mode switch via ACP session/set_mode
    let applied = sess
        .set_config(ConfigPatch {
            mode: Some("plan".into()),
            ..ConfigPatch::default()
        })
        .await
        .unwrap();
    assert_eq!(applied.config.mode, "plan");

    sess.close().await.unwrap();
}

#[tokio::test]
async fn dsh_adapter_fixture_replay_preset_env_and_zstd_history() {
    // 1. Verify --dump-config YAML preset parsing
    let sample_yaml = r#"
plugins:
  - id: permission
    name: '@deepseek-ai/dsh-permission-presets'
    config:
      presets:
        read-only:
          sandbox: read-only
          approval: ask
        workspace-write:
          sandbox: workspace-write
          approval: ask
        danger-full-access:
          sandbox: danger-full-access
          approval: never
"#;
    let parsed_modes = parse_dsh_presets_from_dump(sample_yaml);
    assert_eq!(parsed_modes.len(), 3);
    assert_eq!(parsed_modes[0].id, "read-only");
    assert_eq!(parsed_modes[1].id, "workspace-write");
    assert_eq!(parsed_modes[2].id, "danger-full-access");

    // 2. Verify concatenated-frame .v4.jsonl.zstd history parsing (source.kind filter + compaction replace)
    let tmp = TempDir::new("dsh-hist");
    let cwd = PathBuf::from("/workspace/demo");
    let sess_dir = tmp
        .path()
        .join(encode_dash_cwd_dir(&cwd))
        .join("dsh_hist_01");
    fs::create_dir_all(&sess_dir).unwrap();
    let zstd_path = sess_dir.join("session.v4.jsonl.zstd");
    {
        // Write TWO concatenated zstd frames (matching DSH incremental flush behavior!)
        let mut f = fs::File::create(&zstd_path).unwrap();
        let frame1 = concat!(
            r#"{"kind":"user/message","source":{"kind":"system"},"text":"Injected hook noise"}"#,
            "\n",
            r#"{"kind":"user/message","source":{"kind":"user"},"text":"Check build","cwd":"/workspace/demo"}"#,
            "\n",
            r#"{"kind":"assistant/message","reasoning":"Checking cargo","text":"Building now."}"#,
            "\n"
        );
        let c1 = zstd::stream::encode_all(frame1.as_bytes(), 1).unwrap();
        f.write_all(&c1).unwrap();

        let frame2 = concat!(
            r#"{"surfaceOp":{"op":"replace"},"summary":"Compacted history"}"#,
            "\n",
            r#"{"kind":"tool/call","name":"bash","target":"cargo check","output":"ok"}"#,
            "\n",
            r#"{"kind":"todo/write","todos":[{"text":"Finish check","status":"done"}]}"#,
            "\n"
        );
        let c2 = zstd::stream::encode_all(frame2.as_bytes(), 1).unwrap();
        f.write_all(&c2).unwrap();
    }

    let spawner = FakeProcessSpawner::from_fixture_file(&fixture_path("dsh_session.ndjson"))
        .expect("parse dsh fixture");
    let adapter = DshAdapter::with_spawner(
        spawner.clone(),
        PathBuf::from("/fake/dsh"),
        Some(tmp.path().to_path_buf()),
    );

    let listed = adapter
        .list_sessions(ListQuery {
            cwd: Some(cwd.clone()),
            ..ListQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(listed.items[0].native_id, "dsh_hist_01");

    let hist = adapter
        .read_history("dsh_hist_01", PageReq::default())
        .await
        .unwrap();
    // System-injected user/message MUST be filtered out!
    assert!(!hist.items.iter().any(|it| matches!(
        &it.payload,
        ItemPayload::User { text, .. } if text.contains("Injected hook noise")
    )));
    assert!(hist.items.iter().any(|it| matches!(
        &it.payload,
        ItemPayload::User { text, .. } if text == "Check build"
    )));
    assert!(hist.items.iter().any(|it| matches!(
        &it.payload,
        ItemPayload::Notice {
            code: NoticeCode::Compacted,
            ..
        }
    )));
    assert!(hist.items.iter().any(|it| matches!(
        &it.payload,
        ItemPayload::Tool {
            category: ToolCategory::Command,
            ..
        }
    )));
    assert!(
        hist.items
            .iter()
            .any(|it| matches!(&it.payload, ItemPayload::Todo { .. }))
    );

    // 3. Verify ACP live replay + DSH_PERMISSION_MODE preset passed via extra_env
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut sess = adapter
        .open(
            OpenSpec {
                cwd,
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch {
                    mode: Some("read-only".into()),
                    ..ConfigPatch::default()
                },
            },
            tx,
        )
        .await
        .unwrap();
    assert_eq!(sess.native_id(), "dsh_fix_01");

    let spawns = spawner.captured_spawns();
    assert_eq!(spawns[0].args, vec!["--profile", "acp"]);
    assert!(
        spawns[0]
            .extra_env
            .contains(&("DSH_PERMISSION_MODE".to_string(), "read-only".to_string()))
    );

    let _tref = sess
        .send(
            UserInput {
                text: "Run cargo check".into(),
                ..UserInput::default()
            },
            SendMode::New,
        )
        .await
        .unwrap();

    let mut events = Vec::new();
    let apr = recv_until(&mut rx, &mut events, |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    let apr_id = match apr {
        AdapterEvent::ApprovalRequested { approval_id, .. } => approval_id,
        _ => unreachable!(),
    };
    sess.answer_approval(
        &apr_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    recv_until(&mut rx, &mut events, |e| {
        matches!(
            e,
            AdapterEvent::TurnCompleted {
                status: TurnStatus::Completed,
                ..
            }
        )
    })
    .await;

    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::Assistant { ref text } if text == "Check succeeded.")
    )));

    // Mid-session mode switch on DSH must return Unsupported("modeSwitch"), while reasoning_effort works
    assert!(matches!(
        sess.set_config(ConfigPatch {
            mode: Some("workspace-write".into()),
            ..ConfigPatch::default()
        })
        .await,
        Err(AdapterError::Unsupported(_))
    ));
    let applied = sess
        .set_config(ConfigPatch {
            effort: Some("high".into()),
            ..ConfigPatch::default()
        })
        .await
        .unwrap();
    assert_eq!(applied.config.effort.as_deref(), Some("high"));

    sess.close().await.unwrap();
}

#[tokio::test]
async fn local_history_parsers_and_not_logged_in_classification() {
    // 1. Codex .jsonl.zst rollout parser
    let tmp_cdx = TempDir::new("cdx-hist");
    let cdx_dir = tmp_cdx.path().join("sessions").join("2026").join("11");
    fs::create_dir_all(&cdx_dir).unwrap();
    let rollout_path = cdx_dir.join("rollout-test.jsonl.zst");
    let cdx_jsonl = concat!(
        r#"{"type":"session_meta","payload":{"id":"cdx_rollout_1","cwd":"/workspace/demo"}}"#,
        "\n",
        r#"{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Explain borrow checker"}]}}"#,
        "\n",
        r#"{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Rust enforces aliasing XOR mutability."}]}}"#,
        "\n"
    );
    fs::write(
        &rollout_path,
        zstd::stream::encode_all(cdx_jsonl.as_bytes(), 1).unwrap(),
    )
    .unwrap();
    let cdx_adapter = CodexAdapter::with_spawner(
        FakeProcessSpawner::from_steps(vec![]),
        PathBuf::from("/fake/codex"),
        Some(tmp_cdx.path().to_path_buf()),
    );
    let cdx_hist = cdx_adapter
        .read_history("cdx_rollout_1", PageReq::default())
        .await
        .unwrap();
    assert_eq!(cdx_hist.items.len(), 2);

    // 2. Claude local history + busy external refusal
    let tmp_cld = TempDir::new("cld-hist");
    let cwd = PathBuf::from("/workspace/demo");
    let proj_dir = tmp_cld
        .path()
        .join("projects")
        .join(encode_claude_project_slug(&cwd));
    fs::create_dir_all(&proj_dir).unwrap();
    let cld_file = proj_dir.join("cld_desktop_99.jsonl");
    fs::write(
        &cld_file,
        concat!(
            r#"{"type":"user","cwd":"/workspace/demo","message":{"role":"user","content":"Hello Claude"}}"#,
            "\n",
            r#"{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"Hi there!"}]}}"#,
            "\n"
        ),
    )
    .unwrap();
    let cld_adapter = ClaudeAdapter::with_spawner(
        FakeProcessSpawner::from_steps(vec![]),
        PathBuf::from("/fake/claude"),
        Some(tmp_cld.path().to_path_buf()),
    );
    let cld_hist = cld_adapter
        .read_history("cld_desktop_99", PageReq::default())
        .await
        .unwrap();
    assert_eq!(cld_hist.items.len(), 2);
    // Because file was just written (mtime < 20s), resume without fork MUST fail with SessionBusyElsewhere!
    let (tx_b, _rx_b) = mpsc::unbounded_channel();
    let busy_err = cld_adapter
        .open(
            OpenSpec {
                cwd: cwd.clone(),
                native_id: Some("cld_desktop_99".into()),
                fork: false,
                title: None,
                config: ConfigPatch::default(),
            },
            tx_b,
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(busy_err, AdapterError::SessionBusyElsewhere));

    // 3. Pi tree-structured JSONL branch reconstruction (ignores abandoned branch!)
    let tmp_pi = TempDir::new("pi-hist");
    let pi_dir = tmp_pi.path().join(encode_dash_cwd_dir(&cwd));
    fs::create_dir_all(&pi_dir).unwrap();
    fs::write(
        pi_dir.join("pi_tree_1.jsonl"),
        concat!(
            r#"{"type":"session","id":"pi_tree_1","cwd":"/workspace/demo"}"#,
            "\n",
            r#"{"type":"message","id":"n1","parentId":null,"message":{"role":"user","content":"Root prompt"}}"#,
            "\n",
            r#"{"type":"message","id":"n2_old","parentId":"n1","message":{"role":"assistant","content":[{"type":"text","text":"Abandoned branch reply"}]}}"#,
            "\n",
            r#"{"type":"message","id":"n2_active","parentId":"n1","message":{"role":"assistant","content":[{"type":"text","text":"Active branch reply"}]}}"#,
            "\n"
        ),
    )
    .unwrap();
    let pi_adapter = PiAdapter::with_spawner(
        FakeProcessSpawner::from_steps(vec![]),
        PathBuf::from("/fake/pi"),
        Some(tmp_pi.path().to_path_buf()),
    );
    let pi_hist = pi_adapter
        .read_history("pi_tree_1", PageReq::default())
        .await
        .unwrap();
    assert_eq!(pi_hist.items.len(), 2);
    assert!(!pi_hist.items.iter().any(|it| matches!(
        &it.payload,
        ItemPayload::Assistant { text } if text.contains("Abandoned")
    )));
    assert!(pi_hist.items.iter().any(|it| matches!(
        &it.payload,
        ItemPayload::Assistant { text } if text == "Active branch reply"
    )));

    // 4. NotLoggedIn error classification via FakeProcessSpawner stderr + exit
    let login_fail_spawner = FakeProcessSpawner::from_steps(vec![
        FixtureStep::In {
            expect: json!({ "method": "initialize" }),
        },
        FixtureStep::Stderr {
            text: "Error: Not logged in. Please run `codex login` first.".to_string(),
        },
        FixtureStep::Exit { code: 1 },
    ]);
    let fail_adapter =
        CodexAdapter::with_spawner(login_fail_spawner, PathBuf::from("/fake/codex"), None);
    let (tx_f, _rx_f) = mpsc::unbounded_channel();
    let err = fail_adapter
        .open(
            OpenSpec {
                cwd,
                native_id: None,
                fork: false,
                title: None,
                config: ConfigPatch::default(),
            },
            tx_f,
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(err, AdapterError::NotLoggedIn));
}
