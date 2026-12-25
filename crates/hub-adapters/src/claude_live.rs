//! What a live Claude Code session is doing: the open turn and the messages it still has to answer,
//! the messages waiting in the CLI's own queue, and the background tasks.
//!
//! The CLI answers every message that starts a turn with one `result`. A message sent with priority
//! `now` cuts the running turn short, so two results follow; one the CLI folds into a running turn
//! gets none of its own. `command_lifecycle` frames (2.1.3xx) tell which of the two happened. Older
//! versions send none: there each message is taken to have its own result.

use crate::common::{make_id, now_ms};
use crate::{AdapterEvent, EventSink, QueuedMessage, UserInput};
use hub_proto::{
    BgQueueItem, BgState, BgTerminal, Item, ItemPayload, ItemStatus, TurnStatus, UserVia,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// A message written to the CLI whose `result` is still to come.
struct Awaited {
    uuid: String,
    /// The CLI took it into a turn.
    started: bool,
}

struct OpenTurn {
    id: String,
    awaited: Vec<Awaited>,
    /// How the last `result` that did not end the turn came out.
    last_status: Option<TurnStatus>,
}

struct QueuedInput {
    uuid: String,
    input: UserInput,
    ts: i64,
}

struct Task {
    description: String,
    kind: Option<String>,
    started_at: i64,
    in_background: bool,
}

#[derive(Default)]
struct State {
    /// The turn items without a turn of their own are shown under.
    last_turn: Option<String>,
    open: Option<OpenTurn>,
    /// Events of a message that is being written: sent once it is known to have arrived.
    unannounced: Vec<(String, Vec<AdapterEvent>)>,
    queue: Vec<QueuedInput>,
    tasks: BTreeMap<String, Task>,
    /// The CLI sends the full list of background tasks; single task events no longer count.
    full_task_lists: bool,
    lifecycle_seen: bool,
    interrupt_requested: bool,
}

/// One `result` frame, as far as turns are concerned.
pub(crate) struct ClaudeResult {
    pub status: TurnStatus,
    /// `user_message_uuids`, when the CLI names the messages this result answers.
    pub answers: Option<Vec<String>>,
    /// The turn was started by the CLI itself (a background task reported back).
    pub self_started: bool,
    /// Shown before the end of the turn. `cut_short`: only worth showing if the turn ends here.
    pub notice: Option<AdapterEvent>,
    pub cut_short: bool,
}

pub(crate) struct ClaudeLive {
    sink: EventSink,
    seq: Arc<AtomicU64>,
    turn_index: AtomicU64,
    state: Mutex<State>,
}

impl ClaudeLive {
    pub(crate) fn new(sink: EventSink, seq: Arc<AtomicU64>) -> Self {
        Self {
            sink,
            seq,
            turn_index: AtomicU64::new(0),
            state: Mutex::new(State::default()),
        }
    }

    pub(crate) fn has_open_turn(&self) -> bool {
        self.state.lock().unwrap().open.is_some()
    }

    pub(crate) fn last_turn(&self) -> Option<String> {
        self.state.lock().unwrap().last_turn.clone()
    }

    fn emit(&self, ev: AdapterEvent) {
        let _ = self.sink.send(ev);
    }

    fn user_item(&self, turn: &str, input: &UserInput, via: UserVia) -> [AdapterEvent; 2] {
        let item = Item {
            id: make_id("it"),
            turn: turn.to_string(),
            seq: self.seq.fetch_add(1, Ordering::SeqCst) + 1,
            ts: now_ms(),
            status: ItemStatus::Done,
            agent: None,
            payload: ItemPayload::User {
                text: input.text.clone(),
                attachments: input
                    .attachment_paths
                    .iter()
                    .map(|(b, _)| b.clone())
                    .collect(),
                refs: input.refs.clone(),
                via,
                device: None,
            },
        };
        [
            AdapterEvent::ItemStarted { item: item.clone() },
            AdapterEvent::ItemCompleted { item },
        ]
    }

    /// Registers a message about to be written and returns the turn it belongs to: the open one
    /// when there is one (steering never replaces it), else a new one. Nothing is shown before
    /// [`Self::written`].
    pub(crate) fn begin(&self, uuid: &str, input: &UserInput, via: UserVia) -> String {
        let mut st = self.state.lock().unwrap();
        self.begin_locked(&mut st, uuid, input, via)
    }

    /// Shows a message the CLI has taken into the running turn. No result of its own follows. When
    /// the turn ended just then, it is shown under that one.
    pub(crate) fn joined(&self, input: &UserInput) -> String {
        let st = self.state.lock().unwrap();
        let turn_id = st.last_turn.clone().unwrap_or_else(|| "turn_1".to_string());
        for ev in self.user_item(&turn_id, input, UserVia::Steer) {
            self.emit(ev);
        }
        turn_id
    }

    fn begin_locked(&self, st: &mut State, uuid: &str, input: &UserInput, via: UserVia) -> String {
        let awaited = Awaited {
            uuid: uuid.to_string(),
            started: false,
        };
        let mut events = Vec::with_capacity(3);
        let turn_id = match st.open.as_mut() {
            Some(open) => {
                open.awaited.push(awaited);
                open.id.clone()
            }
            None => {
                let id = make_id("turn");
                events.push(AdapterEvent::TurnStarted {
                    turn_id: id.clone(),
                    index: self.turn_index.fetch_add(1, Ordering::SeqCst) as u32 + 1,
                    started_at: now_ms(),
                });
                st.open = Some(OpenTurn {
                    id: id.clone(),
                    awaited: vec![awaited],
                    last_status: None,
                });
                st.last_turn = Some(id.clone());
                st.interrupt_requested = false;
                id
            }
        };
        events.extend(self.user_item(&turn_id, input, via));
        st.unannounced.push((uuid.to_string(), events));
        turn_id
    }

    /// The message reached the CLI.
    pub(crate) fn written(&self, uuid: &str) {
        let mut st = self.state.lock().unwrap();
        self.announce(&mut st, |u| u == uuid);
    }

    /// The CLI is answering: whatever was being written has arrived, even if the writer has not
    /// got round to saying so.
    pub(crate) fn activity(&self) {
        let mut st = self.state.lock().unwrap();
        if !st.unannounced.is_empty() {
            self.announce(&mut st, |_| true);
        }
    }

    fn announce(&self, st: &mut State, which: impl Fn(&str) -> bool) {
        let mut rest = Vec::new();
        for (uuid, events) in st.unannounced.drain(..) {
            if which(&uuid) {
                events.into_iter().for_each(|ev| self.emit(ev));
            } else {
                rest.push((uuid, events));
            }
        }
        st.unannounced = rest;
    }

    /// The message could not be written: it leaves no trace, and no turn.
    pub(crate) fn not_written(&self, uuid: &str) {
        let mut st = self.state.lock().unwrap();
        let shown = {
            let before = st.unannounced.len();
            st.unannounced.retain(|(u, _)| u != uuid);
            st.unannounced.len() == before
        };
        let Some(open) = st.open.as_mut() else {
            return;
        };
        open.awaited.retain(|a| a.uuid != uuid);
        if open.awaited.is_empty() {
            let status = open.last_status;
            if shown || status.is_some() {
                self.close(&mut st, status.unwrap_or(TurnStatus::Failed));
            } else {
                st.open = None;
            }
        }
    }

    fn close(&self, st: &mut State, status: TurnStatus) {
        if let Some(open) = st.open.take() {
            self.emit(AdapterEvent::TurnCompleted {
                turn_id: open.id,
                status,
                ended_at: now_ms(),
            });
        }
        st.interrupt_requested = false;
    }

    // --- stopping -------------------------------------------------------------------------------

    /// Notes that the user asked to stop, and returns the messages of the open turn the CLI is
    /// known not to have started: without being withdrawn they would run after the stop.
    pub(crate) fn interrupt_requested(&self) -> Vec<String> {
        let mut st = self.state.lock().unwrap();
        st.interrupt_requested = st.open.is_some();
        if !st.lifecycle_seen {
            return Vec::new();
        }
        st.open
            .iter()
            .flat_map(|o| &o.awaited)
            .filter(|a| !a.started)
            .map(|a| a.uuid.clone())
            .collect()
    }

    pub(crate) fn interrupt_failed(&self) {
        self.state.lock().unwrap().interrupt_requested = false;
    }

    pub(crate) fn is_interrupt_requested(&self) -> bool {
        self.state.lock().unwrap().interrupt_requested
    }

    // --- frames from the CLI --------------------------------------------------------------------

    /// `system` / `command_lifecycle`.
    pub(crate) fn lifecycle(&self, uuid: &str, fate: &str) {
        let mut st = self.state.lock().unwrap();
        st.lifecycle_seen = true;
        self.announce(&mut st, |u| u == uuid);
        match fate {
            "started" => {
                if let Some(pos) = st.queue.iter().position(|q| q.uuid == uuid) {
                    self.start_queued(&mut st, pos);
                }
                if let Some(a) = st
                    .open
                    .as_mut()
                    .and_then(|o| o.awaited.iter_mut().find(|a| a.uuid == uuid))
                {
                    a.started = true;
                }
            }
            "cancelled" | "discarded" | "refused" => {
                let before = st.queue.len();
                st.queue.retain(|q| q.uuid != uuid);
                if st.queue.len() != before {
                    self.emit_bg(&st);
                }
                // Started ones still get their result.
                let Some(open) = st.open.as_mut() else {
                    return;
                };
                let waiting = open.awaited.len();
                open.awaited.retain(|a| a.started || a.uuid != uuid);
                if open.awaited.len() != waiting && open.awaited.is_empty() {
                    let status = open.last_status.unwrap_or(TurnStatus::Interrupted);
                    self.close(&mut st, status);
                }
            }
            _ => {}
        }
    }

    /// A queued message left the CLI's queue for a turn of its own, or joined the open one.
    fn start_queued(&self, st: &mut State, pos: usize) {
        let q = st.queue.remove(pos);
        self.begin_locked(st, &q.uuid, &q.input, UserVia::Queue);
        self.announce(st, |u| u == q.uuid);
        self.emit_bg(st);
    }

    /// Ends the turn when this was the last result it waits for.
    pub(crate) fn result(&self, r: ClaudeResult) {
        let mut st = self.state.lock().unwrap();
        self.announce(&mut st, |_| true);
        let Some(open) = st.open.as_mut() else {
            // A turn nobody here asked for (a background task reported back, `/compact`).
            if let Some(notice) = r.notice {
                self.emit(notice);
            }
            return;
        };
        let mut named = false;
        if let Some(ref answers) = r.answers {
            for a in open.awaited.iter_mut() {
                if answers.contains(&a.uuid) {
                    a.started = true;
                    named = true;
                }
            }
        }
        let waiting = open.awaited.len();
        open.awaited.retain(|a| !a.started);
        let someone_elses = r.self_started || (!named && r.answers.is_some());
        if open.awaited.len() == waiting && !someone_elses && !open.awaited.is_empty() {
            open.awaited.remove(0);
        }
        let ends = open.awaited.is_empty();
        open.last_status = Some(r.status);
        if let Some(notice) = r.notice
            && (ends || !r.cut_short)
        {
            self.emit(notice);
        }
        if ends {
            self.close(&mut st, r.status);
            // Without lifecycle frames the next queued message is known to start only by order.
            if !st.lifecycle_seen && !st.queue.is_empty() {
                self.start_queued(&mut st, 0);
            }
        }
    }

    // --- the CLI's own queue --------------------------------------------------------------------

    pub(crate) fn queue_push(&self, uuid: &str, input: UserInput) {
        self.state.lock().unwrap().queue.push(QueuedInput {
            uuid: uuid.to_string(),
            input,
            ts: now_ms(),
        });
    }

    pub(crate) fn queue_remove(&self, uuid: &str) -> bool {
        let mut st = self.state.lock().unwrap();
        let before = st.queue.len();
        st.queue.retain(|q| q.uuid != uuid);
        st.queue.len() != before
    }

    pub(crate) fn queue(&self) -> Vec<QueuedMessage> {
        self.state
            .lock()
            .unwrap()
            .queue
            .iter()
            .map(|q| QueuedMessage {
                id: q.uuid.clone(),
                text: q.input.text.clone(),
                ts: q.ts,
            })
            .collect()
    }

    // --- background tasks -----------------------------------------------------------------------

    /// `task_started`, `task_updated`, `task_notification` and `background_tasks_changed`.
    pub(crate) fn task_frame(&self, subtype: &str, msg: &Value) {
        let mut st = self.state.lock().unwrap();
        let before = background_ids(&st);
        let str_of = |v: &Value, k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
        let is_true = |v: &Value, k: &str| v.get(k).and_then(Value::as_bool) == Some(true);
        let task_id = str_of(msg, "task_id");
        match (subtype, task_id) {
            ("background_tasks_changed", _) => {
                let Some(list) = msg.get("tasks").and_then(Value::as_array) else {
                    return;
                };
                st.full_task_lists = true;
                st.tasks.values_mut().for_each(|t| t.in_background = false);
                let live = list
                    .iter()
                    .filter(|t| !is_true(t, "ambient") && !is_true(t, "awaited"));
                for t in live {
                    let Some(id) = str_of(t, "task_id") else {
                        continue;
                    };
                    let task = st.tasks.entry(id).or_insert_with(|| Task {
                        description: String::new(),
                        kind: None,
                        started_at: now_ms(),
                        in_background: true,
                    });
                    task.in_background = true;
                    task.kind = str_of(t, "task_type").or(task.kind.take());
                    if let Some(d) = str_of(t, "description") {
                        task.description = d;
                    }
                }
            }
            ("task_started", Some(id)) => {
                let kind = str_of(msg, "task_type");
                let backgrounded = match msg.get("is_backgrounded").and_then(Value::as_bool) {
                    Some(b) => b,
                    // Older versions do not say; there a subagent blocks its turn, a shell does not.
                    None => kind.as_deref().is_some_and(|k| k != "local_agent"),
                };
                let listed = st.tasks.get(&id).is_some_and(|t| t.in_background);
                let in_background = if st.full_task_lists {
                    listed
                } else {
                    backgrounded && !is_true(msg, "ambient") && !is_true(msg, "awaited")
                };
                st.tasks.insert(
                    id,
                    Task {
                        description: str_of(msg, "description").unwrap_or_default(),
                        kind,
                        started_at: now_ms(),
                        in_background,
                    },
                );
            }
            ("task_updated", Some(id)) => {
                let patch = msg.get("patch").unwrap_or(&Value::Null);
                let ended = matches!(
                    patch.get("status").and_then(Value::as_str),
                    Some("completed" | "failed" | "killed")
                );
                let full_lists = st.full_task_lists;
                if ended && !full_lists {
                    if let Some(t) = st.tasks.get_mut(&id) {
                        t.in_background = false;
                    }
                } else if let Some(t) = st.tasks.get_mut(&id)
                    && is_true(patch, "is_backgrounded")
                {
                    t.in_background |= !full_lists;
                }
            }
            ("task_notification", Some(id)) => {
                st.tasks.remove(&id);
            }
            _ => {}
        }
        if background_ids(&st) != before {
            self.emit_bg(&st);
        }
    }

    /// Description, `task_type` and start time of a task seen before.
    pub(crate) fn task(&self, task_id: &str) -> Option<(String, Option<String>, i64)> {
        self.state
            .lock()
            .unwrap()
            .tasks
            .get(task_id)
            .map(|t| (t.description.clone(), t.kind.clone(), t.started_at))
    }

    pub(crate) fn background(&self) -> BgState {
        bg_state(&self.state.lock().unwrap())
    }

    fn emit_bg(&self, st: &State) {
        self.emit(AdapterEvent::BgChanged { bg: bg_state(st) });
    }
}

fn background_ids(st: &State) -> Vec<String> {
    st.tasks
        .iter()
        .filter(|(_, t)| t.in_background)
        .map(|(id, _)| id.clone())
        .collect()
}

fn bg_state(st: &State) -> BgState {
    BgState {
        terminals: st
            .tasks
            .iter()
            .filter(|(_, t)| t.in_background)
            .map(|(id, t)| BgTerminal {
                id: id.clone(),
                command: t.description.clone(),
                cwd: String::new(),
                started_at: t.started_at,
                note: t.kind.clone(),
            })
            .collect(),
        queue: st
            .queue
            .iter()
            .map(|q| BgQueueItem {
                id: q.uuid.clone(),
                text: q.input.text.clone(),
                ts: q.ts,
            })
            .collect(),
        ..BgState::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

    fn live() -> (ClaudeLive, UnboundedReceiver<AdapterEvent>) {
        let (tx, rx) = unbounded_channel();
        (ClaudeLive::new(tx, Arc::new(AtomicU64::new(0))), rx)
    }

    fn input(text: &str) -> UserInput {
        UserInput {
            text: text.into(),
            ..Default::default()
        }
    }

    fn result(status: TurnStatus) -> ClaudeResult {
        ClaudeResult {
            status,
            answers: None,
            self_started: false,
            notice: None,
            cut_short: false,
        }
    }

    fn drain(rx: &mut UnboundedReceiver<AdapterEvent>) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            match ev {
                AdapterEvent::TurnStarted { .. } => out.push("start".into()),
                AdapterEvent::TurnCompleted { status, .. } => out.push(format!("{status:?}")),
                AdapterEvent::ItemCompleted {
                    item:
                        Item {
                            payload: ItemPayload::User { text, .. },
                            ..
                        },
                } => out.push(text),
                AdapterEvent::BgChanged { bg } => out.push(format!(
                    "bg {} queue {}",
                    bg.terminals.len(),
                    bg.queue.len()
                )),
                _ => {}
            }
        }
        out
    }

    #[test]
    fn a_steer_keeps_the_turn_and_the_last_result_ends_it() {
        for lifecycle in [false, true] {
            let (l, mut rx) = live();
            let turn = l.begin("a", &input("go"), UserVia::Device);
            l.written("a");
            if lifecycle {
                l.lifecycle("a", "started");
            }
            assert_eq!(l.begin("b", &input("rather this"), UserVia::Steer), turn);
            l.written("b");
            // `now` cut the first run short.
            l.result(result(TurnStatus::Interrupted));
            assert_eq!(drain(&mut rx), ["start", "go", "rather this"]);
            if lifecycle {
                l.lifecycle("b", "started");
            }
            l.result(result(TurnStatus::Completed));
            assert_eq!(drain(&mut rx), ["Completed"]);
        }
    }

    #[test]
    fn a_folded_steer_has_no_result_of_its_own() {
        let (l, mut rx) = live();
        l.begin("a", &input("go"), UserVia::Device);
        l.written("a");
        l.lifecycle("a", "started");
        l.begin("b", &input("also"), UserVia::Steer);
        l.written("b");
        l.lifecycle("b", "started");
        l.lifecycle("b", "completed");
        l.result(result(TurnStatus::Completed));
        assert_eq!(drain(&mut rx), ["start", "go", "also", "Completed"]);
    }

    #[test]
    fn results_of_other_turns_do_not_end_ours() {
        let (l, mut rx) = live();
        l.begin("a", &input("go"), UserVia::Device);
        l.written("a");
        l.result(ClaudeResult {
            self_started: true,
            ..result(TurnStatus::Completed)
        });
        l.result(ClaudeResult {
            answers: Some(vec!["compact".into()]),
            ..result(TurnStatus::Completed)
        });
        assert_eq!(drain(&mut rx), ["start", "go"]);
        l.result(ClaudeResult {
            answers: Some(vec!["a".into()]),
            ..result(TurnStatus::Completed)
        });
        assert_eq!(drain(&mut rx), ["Completed"]);
        l.result(result(TurnStatus::Completed));
        assert!(drain(&mut rx).is_empty(), "no turn is open");
    }

    #[test]
    fn an_unwritten_message_leaves_nothing() {
        let (l, mut rx) = live();
        l.begin("a", &input("go"), UserVia::Device);
        l.not_written("a");
        assert!(drain(&mut rx).is_empty());
        l.begin("b", &input("again"), UserVia::Device);
        l.written("b");
        assert_eq!(drain(&mut rx), ["start", "again"]);
    }

    #[test]
    fn a_withdrawn_message_ends_the_turn_as_interrupted() {
        let (l, mut rx) = live();
        l.begin("a", &input("go"), UserVia::Device);
        l.written("a");
        l.lifecycle("a", "queued");
        assert_eq!(l.interrupt_requested(), ["a"]);
        l.lifecycle("a", "cancelled");
        assert_eq!(drain(&mut rx), ["start", "go", "Interrupted"]);
    }

    #[test]
    fn queued_messages_leave_the_queue_when_the_cli_takes_them() {
        for lifecycle in [false, true] {
            let (l, mut rx) = live();
            l.begin("a", &input("go"), UserVia::Device);
            l.written("a");
            if lifecycle {
                l.lifecycle("a", "started");
            }
            l.queue_push("q", input("later"));
            assert_eq!(l.queue().len(), 1);
            l.result(result(TurnStatus::Completed));
            if lifecycle {
                l.lifecycle("q", "started");
            }
            assert!(l.queue().is_empty());
            l.result(result(TurnStatus::Completed));
            assert_eq!(
                drain(&mut rx),
                [
                    "start",
                    "go",
                    "Completed",
                    "start",
                    "later",
                    "bg 0 queue 0",
                    "Completed"
                ]
            );
        }
    }

    #[test]
    fn background_tasks_from_single_events_and_from_full_lists() {
        let (l, mut rx) = live();
        let start = |id: &str, bg: Value| {
            json!({ "task_id": id, "description": "npm run dev", "task_type": "local_bash",
                "is_backgrounded": bg })
        };
        l.task_frame("task_started", &start("t1", json!(true)));
        l.task_frame("task_started", &start("t2", json!(false)));
        let bg = l.background();
        assert_eq!(bg.terminals.len(), 1);
        assert_eq!(bg.terminals[0].command, "npm run dev");
        l.task_frame(
            "task_updated",
            &json!({ "task_id": "t2", "patch": { "is_backgrounded": true } }),
        );
        assert_eq!(l.background().terminals.len(), 2);
        l.task_frame("task_notification", &json!({ "task_id": "t1" }));
        l.task_frame(
            "task_updated",
            &json!({ "task_id": "t2", "patch": { "status": "killed" } }),
        );
        assert!(l.background().terminals.is_empty());
        assert_eq!(drain(&mut rx).len(), 4);

        l.task_frame(
            "background_tasks_changed",
            &json!({ "tasks": [
                { "task_id": "t3", "task_type": "local_agent", "description": "review" },
                { "task_id": "w", "task_type": "watcher", "description": "", "ambient": true }] }),
        );
        assert_eq!(l.background().terminals.len(), 1);
        l.task_frame("background_tasks_changed", &json!({ "tasks": [] }));
        assert!(l.background().terminals.is_empty());
    }
}
