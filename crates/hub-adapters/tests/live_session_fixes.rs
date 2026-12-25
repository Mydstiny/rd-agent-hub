//! Live sessions against scripted processes: how turns end when the process dies, is stopped,
//! fails or is steered, and what happens to approvals, attachments and stray messages.

use hub_adapters::agy::AgyAdapter;
use hub_adapters::claude::ClaudeAdapter;
use hub_adapters::codex::CodexAdapter;
use hub_adapters::dsh::DshAdapter;
use hub_adapters::pi::PiAdapter;
use hub_adapters::testing::fake_proc::{FakeProcessSpawner, FixtureStep};
use hub_adapters::{
    AdapterError, AdapterEvent, ConfigPatch, HarnessAdapter, LiveSession, OpenSpec, PageReq,
    SendMode, UserInput,
};
use hub_proto::{
    ApprovalState, BlobRef, HarnessId, ItemPayload, NoticeCode, QuestionState, TurnStatus,
};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("rdhub-live-{}", ulid::Ulid::new()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn want(expect: Value) -> FixtureStep {
    FixtureStep::In { expect }
}
fn say(line: Value) -> FixtureStep {
    FixtureStep::Out { line }
}
/// Answers the JSON-RPC request `method`.
fn rpc(method: &str, result: Value) -> [FixtureStep; 2] {
    [
        want(json!({ "method": method })),
        say(json!({ "jsonrpc": "2.0", "id": "$last_id", "result": result })),
    ]
}
/// Answers the Claude control request `subtype`.
fn control(subtype: &str, response: Value) -> [FixtureStep; 2] {
    [
        want(json!({ "type": "control_request", "request": { "subtype": subtype } })),
        say(json!({ "type": "control_response", "response": {
            "subtype": "success", "request_id": "$last_id", "response": response } })),
    ]
}
fn pi_cmd(command: &str, data: Value) -> [FixtureStep; 2] {
    [
        want(json!({ "type": command })),
        say(
            json!({ "type": "response", "id": "$last_id", "command": command, "success": true,
            "data": data }),
        ),
    ]
}

/// What an engine says until a session is open.
fn opening(engine: HarnessId) -> Vec<FixtureStep> {
    let mut steps = Vec::new();
    match engine {
        HarnessId::Claude => steps.extend(control("initialize", json!({}))),
        HarnessId::Codex => {
            steps.extend(rpc("initialize", json!({})));
            steps.extend(rpc("thread/start", json!({ "thread": { "id": "s1" } })));
        }
        HarnessId::Pi => steps.extend(pi_cmd("get_state", json!({ "sessionId": "s1" }))),
        _ => {
            steps.extend(rpc("initialize", json!({ "protocolVersion": 1 })));
            steps.extend(rpc("session/new", json!({ "sessionId": "s1" })));
        }
    }
    steps
}

fn adapter(
    engine: HarnessId,
    scripts: Vec<Vec<FixtureStep>>,
    home: &Path,
) -> Arc<dyn HarnessAdapter> {
    let sp = FakeProcessSpawner::from_multiple_scripts(scripts);
    let (exe, home) = (PathBuf::from("/fake/engine"), Some(home.to_path_buf()));
    match engine {
        HarnessId::Claude => Arc::new(ClaudeAdapter::with_spawner(sp, exe, home)),
        HarnessId::Codex => Arc::new(CodexAdapter::with_spawner(sp, exe, home)),
        HarnessId::Pi => Arc::new(PiAdapter::with_spawner(sp, exe, home)),
        HarnessId::Agy => Arc::new(AgyAdapter::with_spawner(sp, exe, home)),
        HarnessId::Dsh => Arc::new(DshAdapter::with_spawner(sp, exe, home)),
        other => panic!("no fake for {other:?}"),
    }
}

fn spec(cwd: &Path) -> OpenSpec {
    OpenSpec {
        cwd: cwd.to_path_buf(),
        native_id: None,
        fork: false,
        title: None,
        config: ConfigPatch::default(),
    }
}

fn text(t: &str) -> UserInput {
    UserInput {
        text: t.into(),
        ..Default::default()
    }
}

struct Live {
    sess: Box<dyn LiveSession>,
    rx: UnboundedReceiver<AdapterEvent>,
    _adapter: Arc<dyn HarnessAdapter>,
    tmp: Temp,
}

impl Live {
    /// Opens a session whose process goes on with `steps`.
    async fn open(engine: HarnessId, steps: Vec<FixtureStep>) -> Self {
        let tmp = Temp::new();
        let mut script = opening(engine);
        script.extend(steps);
        let adapter = adapter(engine, vec![script], &tmp.0);
        let (tx, rx) = unbounded_channel();
        let sess = adapter.open(spec(&tmp.0), tx).await.unwrap();
        Self {
            sess,
            rx,
            _adapter: adapter,
            tmp,
        }
    }

    /// Events up to and including the first that matches.
    async fn until(&mut self, stop: impl Fn(&AdapterEvent) -> bool) -> Vec<AdapterEvent> {
        let mut seen = Vec::new();
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(5), self.rx.recv())
                .await
                .unwrap_or_else(|_| panic!("event did not come; seen: {seen:#?}"))
                .expect("channel open");
            let done = stop(&ev);
            seen.push(ev);
            if done {
                return seen;
            }
        }
    }

    async fn until_turn_end(&mut self) -> Vec<AdapterEvent> {
        self.until(|e| matches!(e, AdapterEvent::TurnCompleted { .. }))
            .await
    }

    async fn send(&mut self, t: &str) -> String {
        self.sess
            .send(text(t), SendMode::New)
            .await
            .unwrap()
            .turn_id
    }
}

fn status_of(events: &[AdapterEvent]) -> TurnStatus {
    match events.last() {
        Some(AdapterEvent::TurnCompleted { status, .. }) => *status,
        other => panic!("{other:?}"),
    }
}

fn failure_notices(events: &[AdapterEvent]) -> Vec<Value> {
    events
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::Notice {
                code: NoticeCode::HarnessError,
                data,
                ..
            } => data.clone(),
            _ => None,
        })
        .collect()
}

fn assistant_texts(events: &[AdapterEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::ItemCompleted { item } => match &item.payload {
                ItemPayload::Assistant { text } => Some(text.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn is_exit(e: &AdapterEvent) -> bool {
    matches!(e, AdapterEvent::Exited { .. })
}

const ALL: [HarnessId; 5] = [
    HarnessId::Claude,
    HarnessId::Codex,
    HarnessId::Pi,
    HarnessId::Agy,
    HarnessId::Dsh,
];

/// The step that takes a prompt, per engine, and the start of the turn where the engine says so.
fn take_prompt(engine: HarnessId) -> Vec<FixtureStep> {
    match engine {
        HarnessId::Claude => vec![want(json!({ "type": "user" }))],
        HarnessId::Codex => {
            let mut s = rpc("turn/start", json!({ "turn": { "id": "t1" } })).to_vec();
            s.push(say(json!({ "method": "turn/started",
                "params": { "threadId": "s1", "turn": { "id": "t1" } } })));
            s
        }
        HarnessId::Pi => {
            let mut s = pi_cmd("prompt", json!({})).to_vec();
            s.push(say(json!({ "type": "agent_start" })));
            s
        }
        _ => vec![want(json!({ "method": "session/prompt" }))],
    }
}

// --- 2, 3: the process dies -------------------------------------------------------------------

#[tokio::test]
async fn a_process_that_dies_in_a_turn_is_announced_with_its_reason() {
    for engine in ALL {
        let mut steps = take_prompt(engine);
        steps.push(FixtureStep::Stderr {
            text: "panic: out of memory".into(),
        });
        steps.push(FixtureStep::Exit { code: 1 });
        let mut live = Live::open(engine, steps).await;
        live.send("go").await;
        let events = live.until(is_exit).await;
        let Some(AdapterEvent::Exited { reason }) = events.last() else {
            unreachable!()
        };
        assert_eq!(
            reason.as_deref(),
            Some("panic: out of memory"),
            "{engine:?}"
        );
        let notices = failure_notices(&events);
        assert_eq!(notices.len(), 1, "{engine:?}: {notices:?}");
        assert_eq!(notices[0]["code"], "HARNESS_CRASHED", "{engine:?}");
        assert_eq!(notices[0]["message"], "panic: out of memory");
    }
}

#[tokio::test]
async fn after_the_process_died_nothing_starts_and_stopping_reports_the_failure() {
    for engine in ALL {
        let steps = vec![
            FixtureStep::SleepMs { ms: 80 },
            FixtureStep::Exit { code: 0 },
        ];
        let mut live = Live::open(engine, steps).await;
        live.until(is_exit).await;
        assert!(
            live.sess.send(text("hello?"), SendMode::New).await.is_err(),
            "{engine:?}"
        );
        assert!(live.sess.interrupt().await.is_err(), "{engine:?}");
        while let Ok(ev) = live.rx.try_recv() {
            assert!(
                !matches!(
                    ev,
                    AdapterEvent::TurnStarted { .. } | AdapterEvent::ItemStarted { .. }
                ),
                "{engine:?}: {ev:?}"
            );
        }
    }
}

#[tokio::test]
async fn closing_on_purpose_is_no_crash() {
    for engine in [HarnessId::Claude, HarnessId::Pi] {
        let mut live = Live::open(engine, take_prompt(engine)).await;
        live.send("go").await;
        live.sess.close().await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        while let Ok(ev) = live.rx.try_recv() {
            assert!(!is_exit(&ev), "{engine:?}");
        }
    }
}

#[tokio::test]
async fn every_session_of_a_dead_daemon_is_told_and_reopens_on_a_new_one() {
    for engine in [HarnessId::Agy, HarnessId::Dsh] {
        let tmp = Temp::new();
        let mut first = opening(engine);
        first.extend(rpc("session/new", json!({ "sessionId": "s2" })));
        first.extend([
            FixtureStep::SleepMs { ms: 80 },
            FixtureStep::Exit { code: 1 },
        ]);
        let adapter = adapter(engine, vec![first, opening(engine)], &tmp.0);
        let mut receivers = Vec::new();
        let mut sessions = Vec::new();
        for _ in 0..2 {
            let (tx, rx) = unbounded_channel();
            sessions.push(adapter.open(spec(&tmp.0), tx).await.unwrap());
            receivers.push(rx);
        }
        for rx in &mut receivers {
            let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
            assert!(is_exit(&ev.unwrap().unwrap()), "{engine:?}");
        }
        let (tx, _rx) = unbounded_channel();
        adapter.open(spec(&tmp.0), tx).await.unwrap();
    }
}

// --- 7, 14: steering and stopping Claude --------------------------------------------------------

fn result_ok() -> Value {
    json!({ "type": "result", "subtype": "success", "is_error": false, "result": "done" })
}

#[tokio::test]
async fn steering_claude_keeps_one_turn_until_the_last_result() {
    let mut live = Live::open(
        HarnessId::Claude,
        vec![
            want(json!({ "type": "user" })),
            want(json!({ "type": "user", "priority": "now" })),
            say(
                json!({ "type": "result", "subtype": "error_during_execution", "is_error": true,
                "errors": ["cut short"] }),
            ),
            say(
                json!({ "type": "assistant", "message": { "id": "m2", "content": [
                { "type": "text", "text": "the other way" }] } }),
            ),
            say(result_ok()),
        ],
    )
    .await;
    let turn = live.send("go").await;
    let steer = live
        .sess
        .send(text("other way"), SendMode::Steer)
        .await
        .unwrap();
    assert_eq!(steer.turn_id, turn);
    let events = live.until_turn_end().await;
    assert_eq!(status_of(&events), TurnStatus::Completed);
    assert_eq!(assistant_texts(&events), ["the other way"]);
    assert!(failure_notices(&events).is_empty(), "the cut is no failure");
    let starts = events
        .iter()
        .filter(|e| matches!(e, AdapterEvent::TurnStarted { .. }))
        .count();
    assert_eq!(starts, 1);
}

#[tokio::test]
async fn stopping_claude_is_an_interruption_and_the_next_failure_is_a_failure_again() {
    let aborted =
        json!({ "type": "result", "subtype": "error_during_execution", "is_error": true });
    let mut steps = vec![want(json!({ "type": "user" }))];
    steps.push(say(
        json!({ "type": "control_request", "request_id": "p1", "request": {
        "subtype": "can_use_tool", "tool_name": "Bash", "input": { "command": "make" } } }),
    ));
    steps.push(say(json!({ "type": "control_request", "request_id": "q1", "request": {
        "subtype": "can_use_tool", "tool_name": "AskUserQuestion", "input": { "questions": [] } } })));
    steps.extend(control("interrupt", json!({})));
    steps.push(say(
        json!({ "type": "control_cancel_request", "request_id": "p1" }),
    ));
    steps.push(say(
        json!({ "type": "control_cancel_request", "request_id": "q1" }),
    ));
    steps.push(say(aborted.clone()));
    steps.push(want(json!({ "type": "user" })));
    steps.push(say(aborted));
    let mut live = Live::open(HarnessId::Claude, steps).await;
    live.send("go").await;
    live.until(|e| matches!(e, AdapterEvent::QuestionAsked { .. }))
        .await;
    live.sess.interrupt().await.unwrap();
    let events = live.until_turn_end().await;
    assert_eq!(status_of(&events), TurnStatus::Interrupted);
    assert!(failure_notices(&events).is_empty());
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ApprovalResolved {
            state: ApprovalState::Cancelled,
            ..
        }
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::QuestionResolved {
            state: QuestionState::Cancelled,
            ..
        }
    )));

    live.send("again").await;
    let events = live.until_turn_end().await;
    assert_eq!(status_of(&events), TurnStatus::Failed);
    assert_eq!(failure_notices(&events).len(), 1);
}

// --- 24 and other providers behind Claude Code --------------------------------------------------

#[tokio::test]
async fn claude_text_without_stream_events_is_shown_once() {
    let frame = |id: &str, t: &str| {
        json!({ "type": "assistant", "uuid": format!("u-{id}"), "message": { "id": id,
            "content": [{ "type": "text", "text": t }] } })
    };
    let event = |e: Value| say(json!({ "type": "stream_event", "event": e }));
    let mut live = Live::open(
        HarnessId::Claude,
        vec![
            want(json!({ "type": "user" })),
            event(json!({ "type": "message_start", "message": { "id": "m1" } })),
            event(json!({ "type": "content_block_start", "index": 0,
                "content_block": { "type": "text" } })),
            event(json!({ "type": "content_block_delta", "index": 0,
                "delta": { "type": "text_delta", "text": "streamed" } })),
            say(frame("m1", "streamed")),
            event(json!({ "type": "content_block_stop", "index": 0 })),
            say(frame("m2", "not streamed")),
            say(frame("m2", "not streamed")),
            say(json!({ "type": "system", "subtype": "local_command_output", "content": "usage: 1" })),
            say(json!({ "type": "result", "subtype": "success" })),
            want(json!({ "type": "user" })),
            say(json!({ "type": "assistant", "error": "authentication_failed", "message": {
                "model": "<synthetic>", "content": [{ "type": "text",
                    "text": "API Error: 401 Incorrect API key provided" }] } })),
            say(json!({ "type": "result", "subtype": "success", "is_error": true, "usage": null,
                "result": "API Error: 401 Incorrect API key provided" })),
        ],
    )
    .await;
    live.send("go").await;
    let events = live.until_turn_end().await;
    assert_eq!(
        assistant_texts(&events),
        ["streamed", "not streamed", "usage: 1"]
    );
    // No `usage` at all is not "0 tokens in use".
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, AdapterEvent::UsageUpdated { .. }))
    );

    live.send("again").await;
    let events = live.until_turn_end().await;
    assert!(assistant_texts(&events).is_empty());
    let notices = failure_notices(&events);
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["code"], "HARNESS_NOT_LOGGED_IN");
    assert_eq!(
        notices[0]["message"],
        "API Error: 401 Incorrect API key provided"
    );
}

// --- 19: background work ------------------------------------------------------------------------

/// WorkBuddy now and then cuts one reply into two text blocks (the last full stop alone in the second),
/// with an empty thinking block between them.
#[tokio::test]
async fn one_reply_in_two_text_blocks_is_one_item_and_empty_blocks_are_none() {
    let ev = |event: Value| say(json!({ "type": "stream_event", "event": event }));
    let start = |i: u64, kind: &str| {
        ev(json!({ "type": "content_block_start", "index": i, "content_block": { "type": kind } }))
    };
    let delta = |i: u64, key: &str, t: &str| {
        ev(json!({ "type": "content_block_delta", "index": i, "delta": { key: t } }))
    };
    let stop = |i: u64| ev(json!({ "type": "content_block_stop", "index": i }));
    let mut steps = take_prompt(HarnessId::Claude);
    steps.extend([
        ev(json!({ "type": "message_start", "message": { "id": "m1" } })),
        start(0, "text"),
        delta(0, "text", "a hash table is a structure"),
        stop(0),
        start(1, "thinking"),
        delta(1, "thinking", ""),
        stop(1),
        start(2, "text"),
        delta(2, "text", "."),
        stop(2),
        ev(json!({ "type": "message_stop" })),
        say(
            json!({ "type": "assistant", "uuid": "u1", "message": { "id": "m1", "content": [
            { "type": "text", "text": "a hash table is a structure." }] } }),
        ),
        // The next message is a reply of its own.
        ev(json!({ "type": "message_start", "message": { "id": "m2" } })),
        start(0, "thinking"),
        delta(0, "thinking", "hm"),
        stop(0),
        start(1, "text"),
        delta(1, "text", "Done."),
        stop(1),
        ev(json!({ "type": "message_stop" })),
        say(result_ok()),
    ]);
    let mut live = Live::open(HarnessId::Claude, steps).await;
    live.sess.send(text("go"), SendMode::New).await.unwrap();
    let events = live
        .until(|e| matches!(e, AdapterEvent::TurnCompleted { .. }))
        .await;
    assert_eq!(
        assistant_texts(&events),
        ["a hash table is a structure.", "Done."]
    );
    let thoughts = events
        .iter()
        .filter(|e| {
            matches!(e, AdapterEvent::ItemStarted { item }
                if matches!(item.payload, ItemPayload::Reasoning { .. }))
        })
        .count();
    assert_eq!(thoughts, 1, "an empty thinking block is not shown");
    // The second block goes on where the first one ended.
    let offs: Vec<usize> = events
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::ItemDelta { off, text, .. } if text == "." => Some(*off),
            _ => None,
        })
        .collect();
    assert_eq!(offs, ["a hash table is a structure".chars().count()]);
}

#[tokio::test]
async fn claude_background_shells_are_reported() {
    let mut live = Live::open(
        HarnessId::Claude,
        vec![
            want(json!({ "type": "user" })),
            say(
                json!({ "type": "system", "subtype": "task_started", "task_id": "b1",
                "task_type": "local_bash", "description": "npm run dev", "is_backgrounded": true }),
            ),
            say(result_ok()),
        ],
    )
    .await;
    live.send("go").await;
    let events = live.until_turn_end().await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, AdapterEvent::ItemCompleted { item }
        if matches!(item.payload, ItemPayload::Subagent { .. })))
    );
    let bg = live.sess.background().await.unwrap().bg;
    assert_eq!(bg.terminals.len(), 1);
    assert_eq!(bg.terminals[0].command, "npm run dev");
}

// --- 9: stopping with an approval open ------------------------------------------------------------

#[tokio::test]
async fn acp_answers_open_permissions_before_the_cancel() {
    for engine in [HarnessId::Agy, HarnessId::Dsh] {
        let ask = |id: u32, session: &str| {
            say(
                json!({ "jsonrpc": "2.0", "id": id, "method": "session/request_permission",
                "params": { "sessionId": session, "toolCall": { "title": "rm" }, "options": [] } }),
            )
        };
        let cancelled = |id: u32| {
            want(json!({ "id": id, "result": { "outcome": { "outcome": "cancelled" } } }))
        };
        let mut live = Live::open(
            engine,
            vec![
                want(json!({ "method": "session/prompt" })),
                ask(91, "s1"),
                // Order matters: the script would skip an answer that came after the cancel.
                cancelled(91),
                want(json!({ "method": "session/cancel" })),
                // Asked while the stop was under way.
                ask(92, "s1"),
                cancelled(92),
                say(json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "cancelled" } })),
            ],
        )
        .await;
        live.send("go").await;
        live.until(|e| matches!(e, AdapterEvent::ApprovalRequested { .. }))
            .await;
        live.sess.interrupt().await.unwrap();
        let events = live.until_turn_end().await;
        assert_eq!(status_of(&events), TurnStatus::Interrupted, "{engine:?}");
        assert!(events.iter().any(|e| matches!(
            e,
            AdapterEvent::ApprovalResolved {
                state: ApprovalState::Cancelled,
                ..
            }
        )));
    }
}

// --- 15: failures say why -------------------------------------------------------------------------

#[tokio::test]
async fn failed_turns_say_why_on_every_engine() {
    let why = "Incorrect API key provided: 401 Unauthorized";
    for engine in [
        HarnessId::Agy,
        HarnessId::Dsh,
        HarnessId::Pi,
        HarnessId::Codex,
    ] {
        let mut steps = take_prompt(engine);
        match engine {
            HarnessId::Pi => steps.extend([
                say(
                    json!({ "type": "message_end", "message": { "role": "assistant",
                    "stopReason": "error", "errorMessage": why } }),
                ),
                say(json!({ "type": "agent_settled" })),
            ]),
            HarnessId::Codex => steps.extend([
                say(
                    json!({ "method": "error", "params": { "threadId": "s1", "turnId": "t1",
                    "willRetry": false, "error": { "message": why } } }),
                ),
                say(
                    json!({ "method": "turn/completed", "params": { "threadId": "s1", "turn": {
                    "id": "t1", "status": "failed", "error": { "message": why } } } }),
                ),
            ]),
            _ => steps.push(say(json!({ "jsonrpc": "2.0", "id": 3, "error": {
                "code": -32603, "message": "Internal error", "data": { "details": why } } }))),
        }
        let mut live = Live::open(engine, steps).await;
        live.send("go").await;
        let events = live.until_turn_end().await;
        assert_eq!(status_of(&events), TurnStatus::Failed, "{engine:?}");
        let notices = failure_notices(&events);
        assert_eq!(notices.len(), 1, "{engine:?}: said once");
        assert_eq!(notices[0]["code"], "HARNESS_NOT_LOGGED_IN", "{engine:?}");
        assert!(notices[0]["message"].as_str().unwrap().contains(why));
        if engine == HarnessId::Codex {
            assert_eq!(notices[0]["willRetry"], false, "own fields are kept");
        }
    }
}

// --- 16: messages about threads nobody here has open ------------------------------------------------

#[tokio::test]
async fn codex_strangers_are_ignored_refused_and_subagents_ask_through_their_parent() {
    let ask = |id: u32, thread: &str| {
        say(
            json!({ "id": id, "method": "item/commandExecution/requestApproval",
            "params": { "threadId": thread, "turnId": "tx", "itemId": "ix", "command": "ls" } }),
        )
    };
    let mut steps = take_prompt(HarnessId::Codex);
    steps.extend([
        say(
            json!({ "method": "item/completed", "params": { "threadId": "stranger",
            "turnId": "tx", "item": { "id": "x", "type": "agentMessage", "text": "not ours" } } }),
        ),
        ask(71, "stranger"),
        want(json!({ "id": 71, "error": {} })),
        say(json!({ "id": 72, "method": "item/tool/call", "params": { "threadId": "s1" } })),
        want(json!({ "id": 72, "error": { "code": -32601 } })),
        say(json!({ "method": "thread/started", "params": { "thread": {
            "id": "child", "parentThreadId": "s1" } } })),
        ask(73, "child"),
        FixtureStep::SleepMs { ms: 50 },
        say(json!({ "method": "serverRequest/resolved", "params": {
            "threadId": "child", "requestId": 73 } })),
        say(
            json!({ "method": "turn/completed", "params": { "threadId": "s1",
            "turn": { "id": "t1", "status": "interrupted" } } }),
        ),
    ]);
    let mut live = Live::open(HarnessId::Codex, steps).await;
    live.send("go").await;
    let events = live.until_turn_end().await;
    assert!(assistant_texts(&events).is_empty());
    let asked: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            AdapterEvent::ApprovalRequested { turn_id, .. } => Some(turn_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(asked, ["t1"], "only the subagent's, in the parent's turn");
    assert!(events.iter().any(|e| matches!(
        e,
        AdapterEvent::ApprovalResolved {
            state: ApprovalState::Cancelled,
            ..
        }
    )));
}

#[tokio::test]
async fn acp_requests_nobody_can_answer_are_refused() {
    for engine in [HarnessId::Agy, HarnessId::Dsh] {
        let mut live = Live::open(
            engine,
            vec![
                want(json!({ "method": "session/prompt" })),
                say(
                    json!({ "jsonrpc": "2.0", "id": 81, "method": "session/request_permission",
                    "params": { "sessionId": "stranger" } }),
                ),
                want(json!({ "id": 81, "error": {} })),
                say(
                    json!({ "jsonrpc": "2.0", "id": 82, "method": "fs/read_text_file",
                    "params": { "sessionId": "s1" } }),
                ),
                want(json!({ "id": 82, "error": { "code": -32601 } })),
                say(json!({ "jsonrpc": "2.0", "id": 3, "result": { "stopReason": "end_turn" } })),
            ],
        )
        .await;
        live.send("go").await;
        let events = live.until_turn_end().await;
        assert_eq!(status_of(&events), TurnStatus::Completed);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, AdapterEvent::ApprovalRequested { .. }))
        );
    }
}

// --- 17: attachments ------------------------------------------------------------------------------

#[tokio::test]
async fn a_pdf_reaches_claude_as_a_document_and_a_missing_file_stops_the_message() {
    let mut live = Live::open(
        HarnessId::Claude,
        vec![
            want(json!({ "type": "user", "message": { "content": [
                { "type": "document", "title": "a.pdf", "source": { "type": "base64",
                    "media_type": "application/pdf", "data": "JVBERg==" } },
                { "type": "text", "text": "read it" }] } })),
            say(result_ok()),
        ],
    )
    .await;
    let pdf = live.tmp.0.join("blob1");
    std::fs::write(&pdf, "%PDF").unwrap();
    let blob = BlobRef {
        id: "blob1".into(),
        mime: "application/pdf".into(),
        size: 4,
        name: Some("a.pdf".into()),
        width: None,
        height: None,
    };
    let with = |path: PathBuf| UserInput {
        text: "read it".into(),
        attachment_paths: vec![(blob.clone(), path)],
        refs: Vec::new(),
    };
    live.sess.send(with(pdf), SendMode::New).await.unwrap();
    live.until_turn_end().await;

    for engine in ALL {
        let mut live = Live::open(engine, Vec::new()).await;
        let gone = live.tmp.0.join("gone");
        let err = live.sess.send(with(gone), SendMode::New).await.unwrap_err();
        assert!(err.to_string().contains("a.pdf"), "{engine:?}: {err}");
        while let Ok(ev) = live.rx.try_recv() {
            assert!(!matches!(ev, AdapterEvent::TurnStarted { .. }));
        }
    }
}

// --- 18 and the native queue of Codex -----------------------------------------------------------------

#[tokio::test]
async fn codex_fast_off_is_sent_and_its_queue_is_truthful() {
    let tmp = Temp::new();
    let mut script = opening(HarnessId::Codex);
    script.extend(take_prompt(HarnessId::Codex));
    script.extend([
        want(json!({ "method": "thread/queue/add" })),
        say(json!({ "id": "$last_id", "error": { "code": -32600, "message": "queue is full" } })),
        want(json!({ "method": "thread/queue/add" })),
        say(json!({ "id": "$last_id", "result": { "queuedSubmission": { "id": "qs1" } } })),
        FixtureStep::SleepMs { ms: 50 },
        say(json!({ "method": "thread/queue/changed", "params": { "threadId": "s1" } })),
    ]);
    script.extend(rpc("thread/queue/list", json!({ "data": [] })));
    script.extend(rpc(
        "thread/backgroundTerminals/list",
        json!({ "data": [] }),
    ));
    let sp = FakeProcessSpawner::from_steps(script);
    let adapter = CodexAdapter::with_spawner(sp, "/fake/codex".into(), Some(tmp.0.clone()));
    let (tx, mut rx) = unbounded_channel();
    let mut open = spec(&tmp.0);
    open.config.fast = Some(false);
    let mut sess = adapter.open(open, tx).await.unwrap();
    sess.send(text("go"), SendMode::New).await.unwrap();
    let refused = sess.send(text("later"), SendMode::NativeQueue).await;
    assert!(refused.unwrap_err().to_string().contains("queue is full"));
    assert!(sess.native_queue().await.unwrap().is_empty());
    let queued = sess
        .send(text("later"), SendMode::NativeQueue)
        .await
        .unwrap();
    assert_eq!(queued.turn_id, "qs1");
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        if let AdapterEvent::BgChanged { bg } = ev.unwrap().unwrap() {
            assert!(bg.queue.is_empty());
            break;
        }
    }
    assert!(sess.native_queue().await.unwrap().is_empty(), "consumed");
}

// --- 6: a quiet turn in another program ------------------------------------------------------------------

#[tokio::test]
async fn codex_refuses_a_thread_another_program_is_working_in_however_quiet() {
    let tmp = Temp::new();
    let dir = tmp.0.join("sessions/2026/12/25");
    std::fs::create_dir_all(&dir).unwrap();
    let write = |id: &str, end: bool| {
        let path = dir.join(format!("rollout-{id}.jsonl"));
        let ev = |t: &str| {
            format!(
                "{}\n",
                json!({ "type": "event_msg", "payload": { "type": t } })
            )
        };
        let mut body = format!(
            "{}\n{}{}\n",
            json!({ "type": "session_meta", "payload": { "id": id, "cwd": "/w" } }),
            ev("task_started"),
            json!({ "type": "response_item", "payload": { "type": "function_call" } })
        );
        if end {
            body += &ev("task_complete");
        }
        std::fs::write(&path, body).unwrap();
        let quiet = std::time::SystemTime::now() - Duration::from_secs(if end { 2 } else { 300 });
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(quiet)
            .unwrap();
    };
    write("building", false);
    write("finished", true);
    let mut script = rpc("initialize", json!({})).to_vec();
    script.extend(rpc(
        "thread/resume",
        json!({ "thread": { "id": "finished" } }),
    ));
    let adapter = adapter(HarnessId::Codex, vec![script], &tmp.0);
    let busy: Vec<_> = adapter
        .external_activity()
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.native_id)
        .collect();
    assert_eq!(busy, ["building"]);
    let open = |id: &str| OpenSpec {
        native_id: Some(id.into()),
        ..spec(&tmp.0)
    };
    let (tx, _rx) = unbounded_channel();
    let refused = adapter.open(open("building"), tx.clone()).await;
    assert!(matches!(
        refused.err(),
        Some(AdapterError::SessionBusyElsewhere)
    ));
    adapter.open(open("finished"), tx).await.unwrap();
}

// --- 23: histories ------------------------------------------------------------------------------------------

#[tokio::test]
async fn a_history_page_follows_the_file() {
    let tmp = Temp::new();
    let dir = tmp.0.join("projects/-w");
    std::fs::create_dir_all(&dir).unwrap();
    let line = |t: &str| {
        format!(
            "{}\n",
            json!({ "type": "user", "message": { "content": t } })
        )
    };
    let path = dir.join("h1.jsonl");
    std::fs::write(&path, line("one") + &line("two")).unwrap();
    let adapter = adapter(HarnessId::Claude, Vec::new(), &tmp.0);
    let page = |limit| PageReq {
        before: None,
        limit,
    };
    for _ in 0..2 {
        let h = adapter.read_history("h1", page(1)).await.unwrap();
        assert_eq!((h.items.len(), h.more), (1, true));
    }
    std::fs::write(&path, line("one") + &line("two") + &line("three")).unwrap();
    let h = adapter.read_history("h1", page(10)).await.unwrap();
    assert_eq!((h.items.len(), h.more), (3, false));
    assert!(matches!(
        adapter.read_history("nope", page(1)).await,
        Err(AdapterError::NotFound(_))
    ));
}

// --- a handshake that fails ------------------------------------------------------------------------------------

#[tokio::test]
async fn a_failed_handshake_does_not_leave_the_process_behind() {
    use async_trait::async_trait;
    use hub_adapters::common::{ProcessIo, ProcessSpawner, ProcessTerminator, SpawnRequest};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counting(Arc<FakeProcessSpawner>, Arc<AtomicUsize>);
    struct Ended(Box<dyn ProcessTerminator>, Arc<AtomicUsize>);
    #[async_trait]
    impl ProcessTerminator for Ended {
        async fn terminate(&mut self) {
            self.1.fetch_add(1, Ordering::SeqCst);
            self.0.terminate().await;
        }
    }
    #[async_trait]
    impl ProcessSpawner for Counting {
        async fn spawn(&self, req: SpawnRequest) -> hub_adapters::AdapterResult<ProcessIo> {
            let mut io = self.0.spawn(req).await?;
            io.terminator = Box::new(Ended(io.terminator, Arc::clone(&self.1)));
            Ok(io)
        }
    }
    for engine in [HarnessId::Agy, HarnessId::Dsh] {
        let tmp = Temp::new();
        let ended = Arc::new(AtomicUsize::new(0));
        let sp = Arc::new(Counting(
            FakeProcessSpawner::from_steps(vec![
                want(json!({ "method": "initialize" })),
                say(json!({ "jsonrpc": "2.0", "id": "$last_id",
                    "error": { "code": -32000, "message": "wrong version" } })),
            ]),
            Arc::clone(&ended),
        ));
        let (exe, home) = (PathBuf::from("/fake/engine"), Some(tmp.0.clone()));
        let (tx, _rx) = unbounded_channel();
        let failed = match engine {
            HarnessId::Agy => {
                AgyAdapter::with_spawner(sp, exe, home)
                    .open(spec(&tmp.0), tx)
                    .await
            }
            _ => {
                DshAdapter::with_spawner(sp, exe, home)
                    .open(spec(&tmp.0), tx)
                    .await
            }
        };
        assert!(failed.err().unwrap().to_string().contains("wrong version"));
        assert_eq!(ended.load(Ordering::SeqCst), 1, "{engine:?}");
    }
}
