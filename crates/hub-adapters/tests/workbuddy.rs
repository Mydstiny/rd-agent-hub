//! WorkBuddy adapter against scripted processes and hand-written records.

use hub_adapters::testing::fake_proc::{FakeProcessSpawner, FixtureStep, parse_fixture_ndjson};
use hub_adapters::workbuddy::WorkBuddyAdapter;
use hub_adapters::{
    AdapterError, AdapterEvent, ApprovalDecision, ConfigPatch, HarnessAdapter, ListQuery, LoginEnv,
    OneShotReq, OpenSpec, PageReq, QuestionAnswers, SendMode, UserInput,
};
use hub_proto::{
    ApprovalOption, HarnessErrorCode, HarnessId, HarnessState, ItemPayload, ItemStatus, NoticeCode,
    QuestionAnswer, TurnStatus,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const HISTORY: &str = include_str!("fixtures/workbuddy_history.jsonl");
const SESSION: &str = include_str!("fixtures/workbuddy_session.ndjson");

struct Setup {
    dir: PathBuf,
    spawner: Arc<FakeProcessSpawner>,
    adapter: WorkBuddyAdapter,
}

impl Drop for Setup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Setup {
    fn new(steps: Vec<FixtureStep>) -> Self {
        let dir = std::env::temp_dir().join(hub_adapters::common::make_id("wbtest"));
        std::fs::create_dir_all(&dir).unwrap();
        let spawner = FakeProcessSpawner::from_steps(steps);
        let adapter = WorkBuddyAdapter::with_spawner(
            spawner.clone(),
            dir.join("config"),
            dir.join("hub").join("auth.info"),
        );
        Self {
            dir,
            spawner,
            adapter,
        }
    }

    fn auth_file(&self) -> PathBuf {
        self.dir.join("hub").join("auth.info")
    }

    fn signed_in(self) -> Self {
        std::fs::create_dir_all(self.dir.join("hub")).unwrap();
        std::fs::write(self.auth_file(), "opaque").unwrap();
        self
    }

    fn write_history(&self) -> PathBuf {
        let project = self.dir.join("config/projects/some-slug");
        std::fs::create_dir_all(&project).unwrap();
        let file = project.join("wb-1.jsonl");
        let cwd = serde_json::to_string(&self.dir.to_string_lossy()).unwrap();
        let text = HISTORY.replace("@CWD@", cwd.trim_matches('"'));
        std::fs::write(&file, text).unwrap();
        file
    }

    async fn state(&self) -> (HarnessState, Option<HarnessErrorCode>) {
        let p = self.adapter.probe(&LoginEnv::default()).await;
        assert!(p.installed);
        (p.state, p.error)
    }

    fn spec(&self, native_id: Option<&str>, config: ConfigPatch) -> OpenSpec {
        OpenSpec {
            cwd: self.dir.clone(),
            native_id: native_id.map(str::to_string),
            fork: false,
            title: None,
            config,
        }
    }
}

const SIGNED_OUT: (HarnessState, Option<HarnessErrorCode>) = (
    HarnessState::Error,
    Some(HarnessErrorCode::HarnessNotLoggedIn),
);

fn steps(lines: &[Value]) -> Vec<FixtureStep> {
    let text: Vec<String> = lines.iter().map(ToString::to_string).collect();
    parse_fixture_ndjson(&text.join("\n")).unwrap()
}

fn expect_control(subtype: &str) -> Value {
    json!({"dir":"in","expect":{"type":"control_request","request":{"subtype":subtype}}})
}

fn reply(response: Value) -> Value {
    json!({"dir":"out","line":{"type":"control_response","response":{
        "subtype":"success","request_id":"$last_id","response":response}}})
}

fn out(line: Value) -> Value {
    json!({"dir":"out","line":line})
}

async fn until(
    rx: &mut UnboundedReceiver<AdapterEvent>,
    seen: &mut Vec<AdapterEvent>,
    pred: impl Fn(&AdapterEvent) -> bool,
) -> AdapterEvent {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = rx.recv().await.expect("event stream ended");
            seen.push(ev.clone());
            if pred(&ev) {
                return ev;
            }
        }
    })
    .await
    .expect("event did not arrive")
}

fn text(t: &str) -> UserInput {
    UserInput {
        text: t.to_string(),
        ..UserInput::default()
    }
}

#[tokio::test]
async fn probe_is_passive_and_follows_the_hubs_own_auth_file() {
    let s = Setup::new(Vec::new());
    assert_eq!(s.state().await, SIGNED_OUT);
    std::fs::create_dir_all(s.dir.join("hub")).unwrap();
    std::fs::write(s.auth_file(), "").unwrap();
    assert_eq!(s.state().await, SIGNED_OUT);
    std::fs::write(s.auth_file(), "opaque").unwrap();
    assert_eq!(s.state().await, (HarnessState::Ready, None));
    // The CLI leaves this marker when it signs out.
    std::fs::write(s.dir.join("hub/auth.info.logged-out"), "x").unwrap();
    assert_eq!(s.state().await, SIGNED_OUT);
    assert!(s.spawner.captured_spawns().is_empty());
}

#[tokio::test]
async fn nothing_is_started_without_a_sign_in() {
    let s = Setup::new(Vec::new());
    let (tx, _rx) = unbounded_channel();
    let opened = s
        .adapter
        .open(s.spec(None, ConfigPatch::default()), tx)
        .await;
    assert!(matches!(opened.err(), Some(AdapterError::NotLoggedIn)));
    assert!(matches!(
        s.adapter.models(&s.dir).await,
        Err(AdapterError::NotLoggedIn)
    ));
    assert!(s.spawner.captured_spawns().is_empty());
}

/// The CLI answers its control requests before it has repeated the old conversation, so the repeat
/// arrives after the new message went out.
#[tokio::test]
async fn a_late_repeat_of_the_old_conversation_does_not_end_the_new_turn() {
    let said = |id: &str, t: &str| {
        out(
            json!({"type":"assistant","message":{"id":id,"role":"assistant",
            "content":[{"type":"text","text":t}]}}),
        )
    };
    let live = |event: Value| out(json!({"type":"stream_event","event":event}));
    let lines = [
        expect_control("initialize"),
        reply(json!({})),
        expect_control("get_available_models"),
        reply(json!({"models":[]})),
        json!({"dir":"in","expect":{"type":"user"}}),
        said("m-old", "old answer"),
        out(json!({"type":"result","subtype":"success","is_error":false,"result":""})),
        live(json!({"type":"message_start","message":{"id":"m-new"}})),
        live(
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        ),
        live(
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"new answer"}}),
        ),
        live(json!({"type":"content_block_stop","index":0})),
        said("m-new", "new answer"),
        out(json!({"type":"result","subtype":"success","is_error":false,"result":"new answer"})),
    ];
    let s = Setup::new(steps(&lines)).signed_in();
    let (tx, mut rx) = unbounded_channel();
    let mut sess = s
        .adapter
        .open(s.spec(Some("wb-1"), ConfigPatch::default()), tx)
        .await
        .unwrap();
    sess.send(text("again"), SendMode::New).await.unwrap();
    let mut seen = Vec::new();
    until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    let log = format!("{seen:?}");
    assert!(log.contains("new answer"), "{log}");
    assert!(!log.contains("old answer"), "{log}");
}

#[tokio::test]
async fn resumed_session_replays_a_turn_with_approval_question_steer_and_interrupt() {
    let s = Setup::new(parse_fixture_ndjson(SESSION).unwrap()).signed_in();
    let (tx, mut rx) = unbounded_channel();
    let mut sess = s
        .adapter
        .open(
            s.spec(
                Some("wb-1"),
                ConfigPatch {
                    mode: Some("ask".into()),
                    effort: Some("low".into()),
                    ..ConfigPatch::default()
                },
            ),
            tx,
        )
        .await
        .unwrap();

    let spawn = s.spawner.captured_spawns().remove(0);
    assert!(spawn.args[0].ends_with("codebuddy"));
    let joined = spawn.args.join(" ");
    for part in [
        "--permission-mode default",
        "--resume wb-1",
        "--effort low",
        "--include-partial-messages",
    ] {
        assert!(joined.contains(part), "{joined}");
    }
    assert!(!joined.contains("--permission-prompt-tool"));
    let env: BTreeMap<_, _> = spawn.extra_env.into_iter().collect();
    assert_eq!(env["ELECTRON_RUN_AS_NODE"], "1");
    assert_eq!(
        PathBuf::from(&env["CODEBUDDY_AUTH_FILE_PATH"]),
        s.auth_file()
    );

    let models = s.adapter.models(&s.dir).await.unwrap();
    assert_eq!(models[0].id, "demo-model");

    let applied = sess
        .set_config(ConfigPatch {
            model: Some("demo-model".into()),
            effort: Some("high".into()),
            ..ConfigPatch::default()
        })
        .await
        .unwrap();
    assert_eq!(applied.config.effort.as_deref(), Some("high"));

    let mut seen = Vec::new();
    let first = sess.send(text("list files"), SendMode::New).await.unwrap();
    let ask = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    // The result that closed the replay must not have ended anything.
    assert!(
        !seen
            .iter()
            .any(|e| matches!(e, AdapterEvent::TurnCompleted { .. }))
    );
    let AdapterEvent::ApprovalRequested {
        approval_id,
        turn_id,
        options,
        body,
        ..
    } = ask
    else {
        unreachable!()
    };
    assert_eq!(turn_id, first.turn_id);
    assert_eq!(body, "ls");
    // The CLI cannot take permission updates, so "allow for this turn" is not offered.
    assert_eq!(options, [ApprovalOption::Deny, ApprovalOption::Allow]);
    sess.answer_approval(
        &approval_id,
        ApprovalDecision {
            decision: ApprovalOption::Allow,
            note: None,
        },
    )
    .await
    .unwrap();

    let asked = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::QuestionAsked { .. })
    })
    .await;
    let AdapterEvent::QuestionAsked {
        question_id,
        questions,
        ..
    } = asked
    else {
        unreachable!()
    };
    assert_eq!(questions[0].id, "Which one?");
    let answer = QuestionAnswer {
        options: vec!["A".into()],
        other: None,
    };
    sess.answer_question(
        &question_id,
        QuestionAnswers {
            answers: BTreeMap::from([(questions[0].id.clone(), answer)]),
        },
    )
    .await
    .unwrap();

    sess.send(text("be brief"), SendMode::Steer).await.unwrap();
    let done = until(&mut rx, &mut seen, |e| {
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

    let finished: Vec<&ItemPayload> = seen
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::ItemCompleted { item } => Some(&item.payload),
            _ => None,
        })
        .collect();
    let replies: Vec<&str> = finished
        .iter()
        .filter_map(|p| match p {
            ItemPayload::Assistant { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(replies, ["One file.", "Not streamed."]);
    let thoughts = finished
        .iter()
        .filter(|p| matches!(p, ItemPayload::Reasoning { .. }));
    assert_eq!(thoughts.count(), 1);
    assert!(finished.iter().any(|p| matches!(p,
        ItemPayload::Tool { name, output: Some(o), .. } if name == "Bash" && o.text == "a.txt")));
    let usage = seen.iter().rev().find_map(|e| match e {
        AdapterEvent::UsageUpdated { usage } => Some(usage.clone()),
        _ => None,
    });
    let usage = usage.expect("usage");
    // `input_tokens` already contains the cached part.
    assert_eq!((usage.context_used, usage.context_window), (960, 168_000));
    assert_eq!(usage.cost_usd, None);

    sess.send(text("again"), SendMode::New).await.unwrap();
    sess.interrupt().await.unwrap();
    let stopped = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(matches!(
        stopped,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Interrupted,
            ..
        }
    ));
    assert!(!format!("{seen:?}").contains("SECRET"));
    assert!(matches!(
        sess.rename("x").await,
        Err(AdapterError::Unsupported(_))
    ));
    sess.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_sign_in_fails_the_turn_and_shows_in_the_next_probe() {
    const MSG: &str =
        "Authentication required. Please use /login command to sign in to your account";
    let s = Setup::new(steps(&[
        expect_control("initialize"),
        reply(json!({})),
        expect_control("get_available_models"),
        reply(json!({"rawModels":[]})),
        json!({"dir":"in","expect":{"type":"user"}}),
        out(
            json!({"type":"assistant","message":{"id":"m","content":[{"type":"text","text":MSG}],
            "usage":{"input_tokens":0,"output_tokens":0}}}),
        ),
        out(
            json!({"type":"result","subtype":"error_during_execution","is_error":true,
            "errors":[MSG],"usage":{"input_tokens":0,"output_tokens":0}}),
        ),
    ]))
    .signed_in();
    assert_eq!(s.state().await, (HarnessState::Ready, None));
    let (tx, mut rx) = unbounded_channel();
    let mut sess = s
        .adapter
        .open(s.spec(None, ConfigPatch::default()), tx)
        .await
        .unwrap();
    sess.send(text("hi"), SendMode::New).await.unwrap();
    let mut seen = Vec::new();
    let end = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(matches!(
        end,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Failed,
            ..
        }
    ));
    let codes: Vec<&Value> = seen
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::Notice {
                code: NoticeCode::HarnessError,
                data: Some(d),
                ..
            } => Some(&d["code"]),
            _ => None,
        })
        .collect();
    assert_eq!(codes, [&json!("HARNESS_NOT_LOGGED_IN")]);
    assert!(!seen.iter().any(|e| matches!(e,
        AdapterEvent::ItemCompleted { item } if matches!(item.payload, ItemPayload::Assistant { .. }))));

    assert_eq!(s.state().await, SIGNED_OUT);
    // A new sign-in replaces the file and clears the refusal.
    std::fs::write(s.auth_file(), "opaque, renewed").unwrap();
    assert_eq!(s.state().await, (HarnessState::Ready, None));
}

fn sign_in_steps(result: Value) -> Vec<FixtureStep> {
    steps(&[
        expect_control("initialize"),
        reply(json!({"account":{"token":"SECRET"}})),
        json!({"dir":"in","expect":{"type":"control_request",
            "request":{"subtype":"authenticate","methodId":"external"}}}),
        out(
            json!({"type":"control_request","request_id":"auth_url_1","request":{
            "subtype":"auth_url_callback",
            "authState":{"state":"S","authUrl":"https://sign-in.invalid/login?state=S"}}}),
        ),
        json!({"dir":"sleep_ms","ms":50}),
        out(json!({"type":"control_request","request_id":"auth_result_1","request":result})),
    ])
}

// On Windows the CLI opens the page itself.
#[cfg(not(windows))]
#[tokio::test]
async fn sign_in_opens_the_page_and_ends_when_the_cli_stored_it() {
    let s = Setup::new(sign_in_steps(json!({
        "subtype":"auth_result_callback","success":true,
        "userinfo":{"token":"SECRET"}})));
    let urls = Arc::new(Mutex::new(Vec::new()));
    let (seen, file) = (Arc::clone(&urls), s.auth_file());
    s.adapter
        .sign_in(Box::new(move |url| {
            seen.lock().unwrap().push(url);
            // The CLI writes its credential file once the browser part is done.
            std::fs::write(&file, "opaque").unwrap();
        }))
        .await
        .unwrap();
    assert_eq!(
        *urls.lock().unwrap(),
        ["https://sign-in.invalid/login?state=S"]
    );
    assert_eq!(s.state().await, (HarnessState::Ready, None));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(s.dir.join("hub")).unwrap().permissions();
        assert_eq!(mode.mode() & 0o777, 0o700);
    }
    let env: BTreeMap<_, _> = s.spawner.captured_spawns()[0]
        .extra_env
        .clone()
        .into_iter()
        .collect();
    assert!(env.contains_key("BROWSER"));
}

#[tokio::test]
async fn failed_sign_in_reports_the_code_only() {
    let s = Setup::new(sign_in_steps(json!({
        "subtype":"auth_result_callback","success":false,"userinfo":{"token":"SECRET"},
        "error":{"type":"timeout","message":"SECRET detail"}})));
    let err = s
        .adapter
        .sign_in(Box::new(|_| {}))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("timeout") && !err.contains("SECRET"), "{err}");
    assert_eq!(s.state().await, SIGNED_OUT);
}

#[tokio::test]
async fn oneshot_refuses_tools_and_returns_the_result() {
    let s = Setup::new(steps(&[
        expect_control("initialize"),
        reply(json!({})),
        json!({"dir":"in","expect":{"type":"user","message":{"content":"title?"}}}),
        out(
            json!({"type":"control_request","request_id":"perm_1","request":{
            "subtype":"can_use_tool","tool_name":"Bash","input":{"command":"ls"}}}),
        ),
        json!({"dir":"in","expect":{"type":"control_response","response":{
            "request_id":"perm_1","response":{"allowed":false}}}}),
        out(json!({"type":"result","subtype":"success","is_error":false,"result":" A title "})),
    ]))
    .signed_in();
    let req = OneShotReq {
        cwd: s.dir.clone(),
        prompt: "title?".into(),
        timeout_secs: 5,
    };
    assert_eq!(s.adapter.oneshot(req).await.unwrap(), "A title");
    let args = s.spawner.captured_spawns()[0].args.join(" ");
    assert!(args.contains("--no-session-persistence"), "{args}");
}

#[tokio::test]
async fn reads_sessions_history_and_config_from_records() {
    let s = Setup::new(Vec::new());
    s.write_history();
    let page = s.adapter.list_sessions(ListQuery::default()).await.unwrap();
    assert_eq!(page.items.len(), 1);
    let meta = &page.items[0];
    assert_eq!(meta.native_id, "wb-1");
    assert_eq!(meta.cwd, s.dir);
    assert_eq!(meta.title.as_deref(), Some("Listing files"));
    assert_eq!(meta.turn_count, 2);
    assert_eq!(
        (meta.created_at, meta.updated_at),
        (1_790_000_000_000, 1_790_000_004_000)
    );
    let elsewhere = ListQuery {
        cwd: Some(PathBuf::from("/elsewhere")),
        ..ListQuery::default()
    };
    assert!(
        s.adapter
            .list_sessions(elsewhere)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    let config = s.adapter.read_config("wb-1").await.unwrap();
    assert_eq!(config.model.as_deref(), Some("demo-model"));
    assert_eq!(
        config.mode, "",
        "not in the records: the Hub keeps the user's choice"
    );

    let items = s
        .adapter
        .read_history("wb-1", PageReq::default())
        .await
        .unwrap()
        .items;
    let shape: Vec<String> = items
        .iter()
        .map(|it| {
            let body = match &it.payload {
                ItemPayload::User { text, .. } => format!("user {text}"),
                ItemPayload::Assistant { text } => format!("assistant {text}"),
                ItemPayload::Reasoning { text } => format!("reasoning {text}"),
                ItemPayload::Tool {
                    name,
                    target,
                    output,
                    ..
                } => format!(
                    "{name} {target} -> {}",
                    output.as_ref().map_or("", |o| o.text.as_str())
                ),
                other => format!("{other:?}"),
            };
            format!("{} {:?} {body}", it.turn, it.status)
        })
        .collect();
    assert_eq!(
        shape,
        [
            "turn_1 Done user List the files",
            "turn_1 Done reasoning I will run ls.",
            "turn_1 Done Bash ls -> a.txt\nb.txt",
            "turn_1 Failed Read /nope -> no such file",
            "turn_1 Done assistant Two files.",
            "turn_2 Done user Thanks",
        ]
    );
    let last = s
        .adapter
        .read_history(
            "wb-1",
            PageReq {
                before: None,
                limit: 2,
            },
        )
        .await
        .unwrap();
    assert!(last.more);
    assert_eq!(last.items.len(), 2);
    assert!(matches!(
        s.adapter.read_history("nope", PageReq::default()).await,
        Err(AdapterError::NotFound(_))
    ));
}

#[tokio::test]
async fn spectate_follows_appended_records() {
    use std::io::Write;
    let s = Setup::new(Vec::new());
    let file = s.write_history();
    let active = s.adapter.external_activity().await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].native_id, "wb-1");

    let (tx, mut rx) = unbounded_channel();
    let handle = s.adapter.spectate("wb-1", tx).await.unwrap();
    let mut seen = Vec::new();
    until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::ItemCompleted { item }
            if matches!(&item.payload, ItemPayload::User { text, .. } if text == "Thanks"))
    })
    .await;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap();
    writeln!(
        f,
        "{}",
        json!({"id":"r13","type":"function_call","callId":"call_3","name":"Bash",
            "arguments":"{\"command\":\"pwd\"}","timestamp":1_790_000_005_000_i64})
    )
    .unwrap();
    until(
        &mut rx,
        &mut seen,
        |e| matches!(e, AdapterEvent::ItemStarted { item } if item.id == "call_3"),
    )
    .await;
    writeln!(
        f,
        "{}",
        json!({"id":"r14","type":"function_call_result","callId":"call_3","name":"Bash",
            "status":"completed","output":{"type":"text","text":"/tmp"}})
    )
    .unwrap();
    until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::ItemCompleted { item }
            if item.id == "call_3" && item.status == ItemStatus::Done)
    })
    .await;
    handle.stop();
}

#[test]
fn wire_name() {
    assert_eq!(
        serde_json::to_value(HarnessId::Workbuddy).unwrap(),
        json!("workbuddy")
    );
}

fn ask_and_die(end: Vec<Value>) -> Vec<FixtureStep> {
    let mut lines = vec![
        expect_control("initialize"),
        reply(json!({})),
        expect_control("get_available_models"),
        reply(json!({"rawModels":[]})),
        json!({"dir":"in","expect":{"type":"user"}}),
        out(
            json!({"type":"control_request","request_id":"p1","request":{
            "subtype":"can_use_tool","tool_name":"Bash","input":{"command":"make"}}}),
        ),
    ];
    lines.extend(end);
    steps(&lines)
}

/// The fixes to Claude's live session hold here too: same reader, same session.
#[tokio::test]
async fn stopping_withdraws_the_approval_and_is_no_failure_and_a_crash_is_announced() {
    let s = Setup::new(ask_and_die(vec![
        expect_control("steer"),
        reply(json!({"steered": false})),
        expect_control("interrupt"),
        reply(json!({"interrupted": true})),
        out(json!({"type":"control_cancel_request","request_id":"p1"})),
        out(json!({"type":"result","subtype":"error_during_execution","is_error":true})),
        json!({"dir":"stderr","text":"boom"}),
        json!({"dir":"exit"}),
    ]))
    .signed_in();
    let (tx, mut rx) = unbounded_channel();
    let mut sess = s
        .adapter
        .open(s.spec(None, ConfigPatch::default()), tx)
        .await
        .unwrap();
    sess.send(text("go"), SendMode::New).await.unwrap();
    let mut seen = Vec::new();
    until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::ApprovalRequested { .. })
    })
    .await;
    assert!(sess.send(text("no"), SendMode::Steer).await.is_err());
    sess.interrupt().await.unwrap();
    let end = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(matches!(
        end,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Interrupted,
            ..
        }
    ));
    assert!(seen.iter().any(|e| matches!(
        e,
        AdapterEvent::ApprovalResolved {
            state: hub_proto::ApprovalState::Cancelled,
            ..
        }
    )));
    assert!(
        !seen
            .iter()
            .any(|e| matches!(e, AdapterEvent::Notice { .. }))
    );
    let users = seen.iter().filter(|e| {
        matches!(e, AdapterEvent::ItemCompleted { item }
            if matches!(item.payload, ItemPayload::User { .. }))
    });
    assert_eq!(users.count(), 1, "the refused steer is not shown");
    let end = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::Exited { .. })
    })
    .await;
    assert!(matches!(end, AdapterEvent::Exited { reason: Some(r) } if r == "boom"));
}

/// Seen with the real CLI: a stop came back as a success whose text is "Interrupted by user", with the tokens of the
/// whole turn. It read as the model's answer, and the context gauge jumped from 30k to 213k.
#[tokio::test]
async fn a_stop_reported_as_success_is_still_a_stop() {
    let s = Setup::new(steps(&[
        expect_control("initialize"),
        reply(json!({})),
        expect_control("get_available_models"),
        reply(json!({"rawModels":[]})),
        json!({"dir":"in","expect":{"type":"user"}}),
        out(json!({"type":"assistant","message":{"id":"m1","usage":{"input_tokens":30000,"output_tokens":5},
            "content":[{"type":"text","text":"Euler observed"}]}})),
        expect_control("interrupt"),
        reply(json!({"interrupted": true})),
        out(json!({"type":"assistant","message":{"id":"m2","usage":{"input_tokens":213000,"output_tokens":62},
            "content":[{"type":"text","text":"Interrupted by user"}]}})),
        out(json!({"type":"result","subtype":"success","is_error":false,"result":"Interrupted by user",
            "usage":{"input_tokens":213000,"output_tokens":62}})),
    ]))
    .signed_in();
    let (tx, mut rx) = unbounded_channel();
    let mut sess = s
        .adapter
        .open(s.spec(None, ConfigPatch::default()), tx)
        .await
        .unwrap();
    sess.send(text("go"), SendMode::New).await.unwrap();
    let mut seen = Vec::new();
    until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::ItemCompleted { item } if matches!(item.payload, ItemPayload::Assistant { .. }))
    })
    .await;
    sess.interrupt().await.unwrap();
    let end = until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    assert!(matches!(
        end,
        AdapterEvent::TurnCompleted {
            status: TurnStatus::Interrupted,
            ..
        }
    ));
    assert!(!format!("{seen:?}").contains("Interrupted by user"));
    for e in &seen {
        if let AdapterEvent::UsageUpdated { usage } = e {
            assert_eq!(usage.context_used, 30_005);
        }
    }
}

/// An edit the user refused changed nothing, and one that went through counts its real lines.
#[tokio::test]
async fn a_file_change_is_reported_once_it_happened() {
    let edit = |id: &str| {
        json!({"type":"assistant","message":{"id":format!("m-{id}"),"content":[{"type":"tool_use","id":id,
            "name":"Edit","input":{"file_path":format!("/w/{id}.py"),"old_string":"return a - b",
            "new_string":"return a + b"}}]}})
    };
    let result = |id: &str, failed: bool| {
        json!({"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":id,
            "is_error":failed,"content":"x"}]}})
    };
    let s = Setup::new(steps(&[
        expect_control("initialize"),
        reply(json!({})),
        expect_control("get_available_models"),
        reply(json!({"rawModels":[]})),
        json!({"dir":"in","expect":{"type":"user"}}),
        out(edit("refused")),
        out(result("refused", true)),
        out(edit("done")),
        out(result("done", false)),
        out(json!({"type":"result","subtype":"success","is_error":false})),
    ]))
    .signed_in();
    let (tx, mut rx) = unbounded_channel();
    let mut sess = s
        .adapter
        .open(s.spec(None, ConfigPatch::default()), tx)
        .await
        .unwrap();
    sess.send(text("go"), SendMode::New).await.unwrap();
    let mut seen = Vec::new();
    until(&mut rx, &mut seen, |e| {
        matches!(e, AdapterEvent::TurnCompleted { .. })
    })
    .await;
    let changes: Vec<_> = seen
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::ItemCompleted { item } => match &item.payload {
                ItemPayload::Change {
                    path,
                    added,
                    removed,
                    ..
                } => Some((path.as_str(), *added, *removed)),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(changes, vec![("/w/done.py", 1, 1)]);
}
