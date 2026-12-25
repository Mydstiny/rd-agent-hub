//! Whether an engine's own session file says a turn is still running.
//!
//! "The file changed in the last 20 s" is no answer: a long build writes nothing for minutes and
//! looked finished. The tail of the file says where the turn stands; the file's age only bounds how
//! long a turn that never got its end (a crashed run) is believed.

use crate::common::{EXTERNAL_ACTIVITY_WINDOW, FileSignature, RecentlyClosedTracker};
use serde_json::Value;
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// A turn with a tool call still open (a build, a test run) may be silent this long.
pub const QUIET_TOOL_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// A turn waiting for the model may be silent this long.
pub const QUIET_MODEL_TIMEOUT: Duration = Duration::from_secs(10 * 60);

const TAIL_STEPS: [u64; 2] = [256 * 1024, 4 * 1024 * 1024];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscriptTurn {
    /// The last turn has its end in the file.
    Finished,
    /// A turn began and has no end yet.
    Running { tool_open: bool },
    /// The file does not say.
    Unknown,
}

/// Reads the state from the last entries. `whole`: the slice starts at the beginning of the file.
pub type TailJudge = fn(entries: &[Value], whole: bool) -> TranscriptTurn;

/// Answers per file, kept while its `(len, mtime, inode)` stays the same.
pub struct TranscriptStates {
    judge: TailJudge,
    seen: Mutex<HashMap<PathBuf, (FileSignature, TranscriptTurn)>>,
}

const MAX_REMEMBERED: usize = 256;

impl TranscriptStates {
    pub fn new(judge: TailJudge) -> Self {
        Self {
            judge,
            seen: Mutex::new(HashMap::new()),
        }
    }

    pub fn turn(&self, path: &Path) -> TranscriptTurn {
        let Some(sig) = crate::common::file_signature(path) else {
            return TranscriptTurn::Unknown;
        };
        if let Some((known, state)) = self.seen.lock().unwrap().get(path)
            && *known == sig
        {
            return *state;
        }
        let state = read_turn(path, self.judge);
        let mut seen = self.seen.lock().unwrap();
        if seen.len() >= MAX_REMEMBERED && !seen.contains_key(path) {
            seen.clear();
        }
        seen.insert(path.to_path_buf(), (sig, state));
        state
    }

    /// Whether a program other than the Hub is running a turn in this session. `closed` knows which
    /// sessions the Hub itself let go of, whose files may end in the middle of a turn.
    pub fn busy_elsewhere(
        &self,
        native_id: &str,
        path: &Path,
        closed: &RecentlyClosedTracker,
    ) -> bool {
        let Some(age) = file_age(path) else {
            return false;
        };
        if age > QUIET_TOOL_TIMEOUT || closed.wrote_last(native_id, path) {
            return false;
        }
        match self.turn(path) {
            TranscriptTurn::Finished => false,
            TranscriptTurn::Running { tool_open: true } => true,
            TranscriptTurn::Running { tool_open: false } => age <= QUIET_MODEL_TIMEOUT,
            TranscriptTurn::Unknown => age <= EXTERNAL_ACTIVITY_WINDOW,
        }
    }
}

fn file_age(path: &Path) -> Option<Duration> {
    let mtime = std::fs::metadata(path).ok()?.modified().ok()?;
    // A clock a little behind the file's is "just now".
    Some(
        SystemTime::now()
            .duration_since(mtime)
            .unwrap_or(Duration::ZERO),
    )
}

fn read_turn(path: &Path, judge: TailJudge) -> TranscriptTurn {
    let compressed = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zst") || e.eq_ignore_ascii_case("zstd"));
    if compressed {
        return TranscriptTurn::Unknown;
    }
    let mut state = TranscriptTurn::Unknown;
    for step in TAIL_STEPS {
        let Some((entries, whole)) = read_tail_entries(path, step) else {
            return TranscriptTurn::Unknown;
        };
        state = judge(&entries, whole);
        if whole || state != TranscriptTurn::Unknown {
            break;
        }
    }
    state
}

fn read_tail_entries(path: &Path, tail: u64) -> Option<(Vec<Value>, bool)> {
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(tail);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    file.take(tail).read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let mut lines = text.lines();
    if start > 0 {
        lines.next(); // cut in half
    }
    let entries = lines.filter_map(|l| serde_json::from_str(l).ok()).collect();
    Some((entries, start == 0))
}

fn str_at<'a>(v: &'a Value, pointer: &str) -> &'a str {
    v.pointer(pointer).and_then(Value::as_str).unwrap_or("")
}

/// Codex rollouts mark every turn: `task_started` … `task_complete` / `turn_aborted`.
pub fn codex_turn(entries: &[Value], whole: bool) -> TranscriptTurn {
    let mut last_call_open = None;
    for v in entries.iter().rev() {
        let kind = str_at(v, "/payload/type");
        match str_at(v, "/type") {
            "event_msg" => match kind {
                "task_complete" | "turn_complete" | "turn_aborted" => {
                    return TranscriptTurn::Finished;
                }
                "task_started" | "turn_started" => {
                    return TranscriptTurn::Running {
                        tool_open: last_call_open.unwrap_or(false),
                    };
                }
                _ => {}
            },
            "response_item" if last_call_open.is_none() => {
                last_call_open = if kind.ends_with("_call_output") || kind == "message" {
                    Some(false)
                } else if kind.ends_with("_call") {
                    Some(true)
                } else {
                    None
                };
            }
            _ => {}
        }
    }
    // This much output without a mark: the turn's start lies further up. Its end would be close by.
    if !whole && entries.len() > 8 {
        return TranscriptTurn::Running {
            tool_open: last_call_open.unwrap_or(false),
        };
    }
    TranscriptTurn::Unknown
}

/// Claude Code transcripts: the last message of the main conversation tells. The model stopped by
/// itself (`end_turn`) or the user stopped it: finished. A prompt, a tool call or a tool result is
/// waiting for something.
pub fn claude_turn(entries: &[Value], _whole: bool) -> TranscriptTurn {
    for v in entries.iter().rev() {
        if v.get("isSidechain").and_then(Value::as_bool) == Some(true)
            || v.get("isMeta").and_then(Value::as_bool) == Some(true)
        {
            continue;
        }
        match str_at(v, "/type") {
            "assistant" => {
                return match str_at(v, "/message/stop_reason") {
                    "tool_use" => TranscriptTurn::Running { tool_open: true },
                    "pause_turn" => TranscriptTurn::Running { tool_open: false },
                    "" => TranscriptTurn::Unknown,
                    _ => TranscriptTurn::Finished,
                };
            }
            "user" => {
                let content = v.pointer("/message/content");
                let has_result = content
                    .and_then(Value::as_array)
                    .is_some_and(|a| a.iter().any(|b| str_at(b, "/type") == "tool_result"));
                let text = match content {
                    Some(Value::String(s)) => s.as_str(),
                    Some(Value::Array(a)) => a
                        .iter()
                        .find_map(|b| b.get("text").and_then(Value::as_str))
                        .unwrap_or(""),
                    _ => "",
                };
                if text.starts_with("[Request interrupted by user") {
                    return TranscriptTurn::Finished;
                }
                // Local commands run without the model; a summary stands where a turn may or may
                // not go on.
                if text.starts_with("<local-command-")
                    || text.starts_with("<command-name>")
                    || text.starts_with("<bash-")
                    || v.get("isCompactSummary").and_then(Value::as_bool) == Some(true)
                {
                    return TranscriptTurn::Unknown;
                }
                // Without a stop reason anywhere (old versions) a prompt alone proves little, but it
                // is still unanswered.
                return TranscriptTurn::Running {
                    tool_open: has_result && more_results_expected(entries),
                };
            }
            "system" if str_at(v, "/subtype") == "turn_duration" => {
                return TranscriptTurn::Finished;
            }
            _ => {}
        }
    }
    TranscriptTurn::Unknown
}

/// Of several parallel calls, one has answered and another (say, the long one) has not.
fn more_results_expected(entries: &[Value]) -> bool {
    let mut answered = std::collections::HashSet::new();
    for v in entries.iter().rev() {
        let blocks = v.pointer("/message/content").and_then(Value::as_array);
        match (str_at(v, "/type"), blocks) {
            ("user", Some(blocks)) => {
                let before = answered.len();
                answered.extend(
                    blocks
                        .iter()
                        .filter_map(|b| b.get("tool_use_id").and_then(Value::as_str)),
                );
                if answered.len() == before {
                    return false; // the prompt
                }
            }
            ("assistant", Some(blocks)) => {
                let mut calls = blocks
                    .iter()
                    .filter(|b| str_at(b, "/type") == "tool_use")
                    .filter_map(|b| b.get("id").and_then(Value::as_str))
                    .peekable();
                if calls.peek().is_none() {
                    return false;
                }
                if calls.any(|id| !answered.contains(id)) {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

/// Pi session files: like Claude's, with `stopReason` and `toolResult` messages.
pub fn pi_turn(entries: &[Value], _whole: bool) -> TranscriptTurn {
    for v in entries.iter().rev() {
        if str_at(v, "/type") != "message" {
            continue;
        }
        return match str_at(v, "/message/role") {
            "assistant" => match str_at(v, "/message/stopReason") {
                "toolUse" => TranscriptTurn::Running { tool_open: true },
                "" => TranscriptTurn::Unknown,
                _ => TranscriptTurn::Finished,
            },
            "user" | "toolResult" => TranscriptTurn::Running { tool_open: false },
            _ => TranscriptTurn::Unknown,
        };
    }
    TranscriptTurn::Unknown
}

/// WorkBuddy records: the desktop app ends a turn with `acp-terminal-state`; the CLI does not, so
/// a finished answer at the end proves nothing.
pub fn workbuddy_turn(entries: &[Value], _whole: bool) -> TranscriptTurn {
    for v in entries.iter().rev() {
        return match (str_at(v, "/type"), str_at(v, "/role")) {
            ("acp-terminal-state", _) => TranscriptTurn::Finished,
            // Stopping a turn closes its open call with this and writes nothing after it.
            ("function_call_result", _)
                if str_at(v, "/status") == "incomplete"
                    && str_at(v, "/output/text") == "Interrupted by user" =>
            {
                TranscriptTurn::Finished
            }
            ("function_call", _) => TranscriptTurn::Running { tool_open: true },
            ("function_call_result" | "reasoning", _) => {
                TranscriptTurn::Running { tool_open: false }
            }
            ("message", "user")
                if v.pointer("/providerData/isMeta").and_then(Value::as_bool) != Some(true) =>
            {
                TranscriptTurn::Running { tool_open: false }
            }
            ("message", "assistant") => TranscriptTurn::Unknown,
            _ => continue,
        };
    }
    TranscriptTurn::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs::FileTimes;

    fn ev(kind: &str) -> Value {
        json!({ "type": "event_msg", "payload": { "type": kind } })
    }
    fn resp(kind: &str) -> Value {
        json!({ "type": "response_item", "payload": { "type": kind } })
    }

    #[test]
    fn a_stopped_workbuddy_call_ends_its_turn_and_a_denied_one_does_not() {
        let result = |text: &str| {
            [
                json!({ "type": "function_call", "callId": "c" }),
                json!({ "type": "function_call_result", "callId": "c", "status": "incomplete",
                    "output": { "type": "text", "text": text } }),
            ]
        };
        assert_eq!(
            workbuddy_turn(&result("Interrupted by user"), true),
            TranscriptTurn::Finished
        );
        assert_eq!(
            workbuddy_turn(&result("Denied by user"), true),
            TranscriptTurn::Running { tool_open: false }
        );
    }

    #[test]
    fn codex_marks_decide() {
        let run = |tool_open| TranscriptTurn::Running { tool_open };
        assert_eq!(
            codex_turn(&[ev("task_started"), resp("function_call")], true),
            run(true)
        );
        assert_eq!(
            codex_turn(
                &[
                    ev("task_started"),
                    resp("function_call"),
                    resp("function_call_output"),
                    ev("token_count")
                ],
                true
            ),
            run(false)
        );
        for end in ["task_complete", "turn_aborted"] {
            assert_eq!(
                codex_turn(
                    &[ev("task_started"), ev(end), ev("thread_settings_applied")],
                    true
                ),
                TranscriptTurn::Finished
            );
        }
        assert_eq!(
            codex_turn(&[resp("message")], true),
            TranscriptTurn::Unknown
        );
        let long: Vec<Value> = (0..20).map(|_| resp("custom_tool_call")).collect();
        assert_eq!(codex_turn(&long, false), run(true));
    }

    #[test]
    fn claude_last_message_decides() {
        let assistant = |stop: Value, id: &str| {
            json!({ "type": "assistant", "message": { "stop_reason": stop,
                "content": [{ "type": "tool_use", "id": id }] } })
        };
        let result = |id: &str| {
            json!({ "type": "user", "message": { "content": [
                { "type": "tool_result", "tool_use_id": id }] } })
        };
        let user = |t: &str| json!({ "type": "user", "message": { "content": t } });
        let run = |tool_open| TranscriptTurn::Running { tool_open };
        let trailer = json!({ "type": "cost-state" });

        let t = |e: &[Value]| claude_turn(e, true);
        assert_eq!(t(&[user("go")]), run(false));
        assert_eq!(
            t(&[user("go"), assistant(json!("tool_use"), "a")]),
            run(true)
        );
        assert_eq!(
            t(&[user("go"), assistant(json!("tool_use"), "a"), result("a")]),
            run(false)
        );
        // Two calls at once: the quick one answered, the build still runs.
        assert_eq!(
            t(&[
                user("go"),
                assistant(json!("tool_use"), "a"),
                assistant(json!("tool_use"), "b"),
                result("a")
            ]),
            run(true)
        );
        assert_eq!(
            t(&[user("go"), assistant(json!("end_turn"), "a"), trailer]),
            TranscriptTurn::Finished
        );
        assert_eq!(
            t(&[
                assistant(json!("tool_use"), "a"),
                user("[Request interrupted by user]")
            ]),
            TranscriptTurn::Finished
        );
        assert_eq!(t(&[assistant(Value::Null, "a")]), TranscriptTurn::Unknown);
    }

    #[test]
    fn a_quiet_running_turn_stays_busy_until_the_long_timeout_and_a_finished_one_is_free() {
        let dir = std::env::temp_dir().join(format!("rdhub-tstate-{}", ulid::Ulid::new()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("s.jsonl");
        let states = TranscriptStates::new(codex_turn);
        let closed = RecentlyClosedTracker::default();
        let write = |entries: &[Value], quiet_secs: u64| {
            let text: String = entries.iter().map(|v| format!("{v}\n")).collect();
            std::fs::write(&path, text).unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_times(
                    FileTimes::new()
                        .set_modified(SystemTime::now() - Duration::from_secs(quiet_secs)),
                )
                .unwrap();
        };
        let building = [ev("task_started"), resp("function_call")];
        for (quiet, busy) in [(1, true), (15 * 60, true), (31 * 60, false)] {
            write(&building, quiet);
            assert_eq!(states.busy_elsewhere("s", &path, &closed), busy, "{quiet}");
        }
        let thinking = [ev("task_started"), resp("message")];
        for (quiet, busy) in [(5 * 60, true), (15 * 60, false)] {
            write(&thinking, quiet);
            assert_eq!(states.busy_elsewhere("s", &path, &closed), busy, "{quiet}");
        }
        write(&[ev("task_started"), ev("task_complete")], 1);
        assert!(!states.busy_elsewhere("s", &path, &closed));
        write(&[resp("message")], 1);
        assert!(states.busy_elsewhere("s", &path, &closed));
        // The Hub stopped this one itself, in the middle of a turn.
        write(&building, 60);
        closed.record("s");
        assert!(!states.busy_elsewhere("s", &path, &closed));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
