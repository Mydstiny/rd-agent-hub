//! Read-only access to Antigravity's local records: the conversation summary databases of the
//! desktop app (`~/.gemini/antigravity`) and of the `agy` CLI (`~/.gemini/antigravity-cli`), the
//! CLI's presence locks, and the per-conversation `brain/<id>/.system_generated/logs/transcript.jsonl`.
//!
//! The `agy acp` server refuses to load or resume a conversation owned by the desktop app ("belongs
//! to another app"), so for those the Hub can only show them: run status from the summary database,
//! history and subagents from the transcript.

use crate::classify::classify_tool;
use crate::common::stable_id;
use hub_proto::{Item, ItemPayload, ItemStatus, SubagentState, ToolOutput, UserVia};
use serde_json::Value;
use std::path::{Path, PathBuf};

/// `app_data_dir` value of conversations owned by the Antigravity desktop app.
pub(crate) const DESKTOP_APP_DATA_DIR: &str = "antigravity";

/// One row of `conversation_summaries`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AgySummary {
    pub id: String,
    pub parent: String,
    pub title: String,
    pub status: String,
    pub not_fully_idle: bool,
    pub app_data_dir: String,
    pub agent_name: String,
    pub step_count: i64,
    pub modified_ms: i64,
}

impl AgySummary {
    /// The conversation itself is generating, or one of its subagents still is.
    pub fn is_busy(&self) -> bool {
        self.status.ends_with("_RUNNING") || self.not_fully_idle
    }
}

fn gemini_dir() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".gemini"))
}

/// Summary databases, desktop app first (it carries run status; the CLI's copy does not).
pub(crate) fn summary_db_paths() -> Vec<PathBuf> {
    let Some(g) = gemini_dir() else {
        return Vec::new();
    };
    ["antigravity", "antigravity-cli"]
        .iter()
        .map(|d| g.join(d).join("conversation_summaries.db"))
        .filter(|p| p.is_file())
        .collect()
}

/// Reads summary rows matching `filter` (an SQL condition on `conversation_summaries`) from every
/// summary database, first database winning on duplicate ids.
pub(crate) fn read_summaries(
    dbs: &[PathBuf],
    filter: &str,
    args: &[&str],
    limit: usize,
) -> Vec<AgySummary> {
    let mut out: Vec<AgySummary> = Vec::new();
    for db in dbs {
        let Ok(conn) = rusqlite::Connection::open_with_flags(
            db,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ) else {
            continue;
        };
        let sql = format!(
            "SELECT conversation_id, COALESCE(parent_conversation_id, ''), COALESCE(title, ''), \
             COALESCE(status, ''), COALESCE(not_fully_idle, 0), COALESCE(app_data_dir, ''), \
             COALESCE(agent_name, ''), COALESCE(step_count, 0), \
             COALESCE(CAST(strftime('%s', last_modified_time) AS INTEGER) * 1000, 0) \
             FROM conversation_summaries WHERE {filter} \
             ORDER BY last_modified_time DESC LIMIT {limit}"
        );
        let Ok(mut stmt) = conn.prepare(&sql) else {
            continue;
        };
        let params = rusqlite::params_from_iter(args.iter());
        let Ok(rows) = stmt.query_map(params, |r| {
            Ok(AgySummary {
                id: r.get(0)?,
                parent: r.get(1)?,
                title: r.get(2)?,
                status: r.get(3)?,
                not_fully_idle: r.get::<_, i64>(4).unwrap_or(0) != 0,
                app_data_dir: r.get(5)?,
                agent_name: r.get(6)?,
                step_count: r.get(7)?,
                modified_ms: r.get(8)?,
            })
        }) else {
            continue;
        };
        for row in rows.flatten() {
            if !out.iter().any(|o| o.id == row.id) {
                out.push(row);
            }
        }
    }
    out
}

/// The summary row of one conversation, if any database has it.
pub(crate) fn summary_of(native_id: &str) -> Option<AgySummary> {
    read_summaries(&summary_db_paths(), "conversation_id = ?1", &[native_id], 1)
        .into_iter()
        .next()
}

/// The app a conversation belongs to; `None` when no record names it.
pub(crate) fn owner_app(native_id: &str) -> Option<hub_proto::HarnessApp> {
    summary_of(native_id).map(|s| {
        if s.app_data_dir == DESKTOP_APP_DATA_DIR {
            hub_proto::HarnessApp::Desktop
        } else {
            hub_proto::HarnessApp::Cli
        }
    })
}

/// Whether the conversation belongs to the desktop app (the CLI's ACP server cannot load it).
pub(crate) fn is_desktop_app_conversation(native_id: &str) -> bool {
    summary_of(native_id).is_some_and(|s| s.app_data_dir == DESKTOP_APP_DATA_DIR)
}

/// Top-level conversations that are running now (desktop app conversations generating, or with a
/// subagent still generating). A running subagent marks its top-level parent busy.
pub(crate) fn busy_top_level_ids() -> Vec<String> {
    let busy = read_summaries(
        &summary_db_paths(),
        "status LIKE '%RUNNING' OR COALESCE(not_fully_idle, 0) != 0",
        &[],
        200,
    );
    let mut out: Vec<String> = Vec::new();
    for row in busy.into_iter().filter(AgySummary::is_busy) {
        let top = if row.parent.is_empty() {
            row.id
        } else {
            row.parent
        };
        if !out.contains(&top) {
            out.push(top);
        }
    }
    out
}

/// Whether a CLI presence lock is held right now. The CLI leaves `<id>.lock` files behind after it
/// exits, so the file existing means nothing; only a lock that cannot be shared is a live session.
pub(crate) fn presence_lock_held(lock_path: &Path) -> bool {
    let Ok(file) = std::fs::File::open(lock_path) else {
        return false;
    };
    match file.try_lock_shared() {
        Ok(()) => {
            let _ = file.unlock();
            false
        }
        Err(std::fs::TryLockError::WouldBlock) => true,
        Err(std::fs::TryLockError::Error(_)) => false,
    }
}

/// `brain/<id>/.system_generated/logs/transcript.jsonl` of the desktop app or the CLI.
pub(crate) fn brain_transcript_path(native_id: &str) -> Option<PathBuf> {
    if native_id.is_empty() || native_id.contains('/') || native_id.contains("..") {
        return None;
    }
    let g = gemini_dir()?;
    ["antigravity", "antigravity-cli"]
        .iter()
        .map(|d| {
            g.join(d)
                .join("brain")
                .join(native_id)
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl")
        })
        .find(|p| p.is_file())
}

fn rfc3339_ms(v: Option<&Value>) -> Option<i64> {
    v.and_then(Value::as_str)
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|d| d.timestamp_millis())
}

/// Removes the `<USER_REQUEST>` wrapper and the trailing metadata blocks Antigravity adds.
fn clean_user_text(raw: &str) -> String {
    if let Some(start) = raw.find("<USER_REQUEST>") {
        let body = &raw[start + "<USER_REQUEST>".len()..];
        let end = body.find("</USER_REQUEST>").unwrap_or(body.len());
        return body[..end].trim().to_string();
    }
    raw.trim().to_string()
}

fn tool_arg_text(args: &Value, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(v) = args.get(*k) {
            let s = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            // Arguments are JSON-encoded strings in the transcript (`"\"ls -la\""`).
            let s = serde_json::from_str::<String>(&s).unwrap_or(s);
            let s = s.trim().to_string();
            if !s.is_empty() {
                return Some(s);
            }
        }
    }
    None
}

/// Converts transcript lines into Items. `agent` scopes the items to a subagent (its id).
pub(crate) fn transcript_items(lines: &[Value], native_id: &str, agent: Option<&str>) -> Vec<Item> {
    let mut items = Vec::new();
    let mut seq = 0u64;
    let mut turn = 0u32;
    let mut last_ts = 0i64;
    for v in lines {
        let ty = v.get("type").and_then(Value::as_str).unwrap_or("");
        let step = v.get("step_index").and_then(Value::as_i64).unwrap_or(-1);
        let ts = rfc3339_ms(v.get("created_at")).unwrap_or(last_ts);
        last_ts = ts;
        let key = format!("{native_id}:{step}");
        let mut push = |suffix: &str, status: ItemStatus, payload: ItemPayload, turn: u32| {
            seq += 1;
            items.push(Item {
                id: stable_id("agy_tr", &format!("{key}:{suffix}")),
                turn: format!("turn_{}", turn.max(1)),
                seq,
                ts,
                status,
                agent: agent.map(ToString::to_string),
                payload,
            });
        };
        match ty {
            "USER_INPUT" => {
                turn += 1;
                let text = clean_user_text(v.get("content").and_then(Value::as_str).unwrap_or(""));
                if !text.is_empty() {
                    push(
                        "user",
                        ItemStatus::Done,
                        ItemPayload::User {
                            text,
                            attachments: Vec::new(),
                            refs: Vec::new(),
                            via: UserVia::Desktop,
                            device: None,
                        },
                        turn,
                    );
                }
            }
            "PLANNER_RESPONSE" => {
                let running = v.get("status").and_then(Value::as_str) != Some("DONE");
                if let Some(text) = v
                    .get("thinking")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    push(
                        "thinking",
                        ItemStatus::Done,
                        ItemPayload::Reasoning {
                            text: text.to_string(),
                        },
                        turn,
                    );
                }
                if let Some(text) = v
                    .get("content")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    push(
                        "text",
                        if running {
                            ItemStatus::Running
                        } else {
                            ItemStatus::Done
                        },
                        ItemPayload::Assistant {
                            text: text.to_string(),
                        },
                        turn,
                    );
                }
                if let Some(calls) = v.get("tool_calls").and_then(Value::as_array) {
                    for (i, call) in calls.iter().enumerate() {
                        let name = call.get("name").and_then(Value::as_str).unwrap_or("tool");
                        if name == "update_focus" {
                            continue;
                        }
                        let args = call.get("args").cloned().unwrap_or(Value::Null);
                        let target = tool_arg_text(
                            &args,
                            &[
                                "toolSummary",
                                "CommandLine",
                                "AbsolutePath",
                                "Path",
                                "TargetFile",
                                "Url",
                                "Query",
                                "SearchPath",
                            ],
                        )
                        .unwrap_or_default();
                        let class = classify_tool(name, None);
                        push(
                            &format!("tool{i}"),
                            if running {
                                ItemStatus::Running
                            } else {
                                ItemStatus::Done
                            },
                            ItemPayload::Tool {
                                category: class.category,
                                name: name.to_string(),
                                verb_key: class.verb_key.to_string(),
                                target,
                                output: None,
                                stats: None,
                                images: None,
                            },
                            turn,
                        );
                    }
                }
            }
            "GENERIC" => {
                // Tool results: attach to the last tool item when it has no output yet.
                let text = v.get("content").and_then(Value::as_str).unwrap_or("");
                if let Some(Item {
                    payload: ItemPayload::Tool { output, .. },
                    status,
                    ..
                }) = items.iter_mut().rev().find(|it| {
                    matches!(it.payload, ItemPayload::Tool { ref output, .. } if output.is_none())
                }) {
                    const MAX: usize = 8 * 1024;
                    let truncated = text.len() > MAX;
                    let mut cut = text.len().min(MAX);
                    while !text.is_char_boundary(cut) {
                        cut -= 1;
                    }
                    *output = Some(ToolOutput {
                        text: text[..cut].to_string(),
                        truncated,
                        blob: None,
                    });
                    *status = ItemStatus::Done;
                }
            }
            _ => {}
        }
    }
    items
}

/// Reads and converts a whole transcript (blocking).
pub(crate) fn read_transcript_items(native_id: &str, agent: Option<&str>) -> Option<Vec<Item>> {
    let path = brain_transcript_path(native_id)?;
    let text = std::fs::read_to_string(path).ok()?;
    let lines: Vec<Value> = text
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .collect();
    let scope = agent.map(|a| format!("{native_id}:{a}"));
    Some(transcript_items(
        &lines,
        scope.as_deref().unwrap_or(native_id),
        agent,
    ))
}

/// The task a subagent was given: the first `USER_INPUT` within the first 64 KiB of its transcript.
fn first_user_request(native_id: &str) -> Option<String> {
    use std::io::Read;
    let path = brain_transcript_path(native_id)?;
    let mut buf = Vec::with_capacity(16 * 1024);
    std::fs::File::open(path)
        .ok()?
        .take(64 * 1024)
        .read_to_end(&mut buf)
        .ok()?;
    let text = String::from_utf8_lossy(&buf);
    text.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v.get("type").and_then(Value::as_str) == Some("USER_INPUT"))
        .and_then(|v| {
            v.get("content")
                .and_then(Value::as_str)
                .map(clean_user_text)
        })
        .filter(|t| !t.is_empty())
}

/// Subagent items for the children of `parent_id` recorded in the summary databases.
pub(crate) fn subagent_items(parent_id: &str) -> Vec<Item> {
    let mut rows = read_summaries(
        &summary_db_paths(),
        "parent_conversation_id = ?1",
        &[parent_id],
        200,
    );
    rows.sort_by_key(|r| r.modified_ms);
    rows.into_iter()
        .enumerate()
        .map(|(i, r)| {
            let running = r.status.ends_with("_RUNNING");
            let task = first_user_request(&r.id);
            let name = if !r.title.trim().is_empty() {
                r.title.trim().to_string()
            } else if let Some(first_line) = task
                .as_deref()
                .and_then(|t| t.lines().map(str::trim).find(|l| !l.is_empty()))
            {
                first_line.chars().take(80).collect()
            } else if !r.agent_name.is_empty() && r.agent_name != "self" {
                r.agent_name.clone()
            } else {
                format!("subagent {}", &r.id[..r.id.len().min(8)])
            };
            let summary = task.map(|t| t.chars().take(400).collect::<String>());
            Item {
                id: stable_id("agy_sub", &format!("{parent_id}:{}", r.id)),
                turn: "turn_1".to_string(),
                seq: i as u64 + 1,
                ts: r.modified_ms,
                status: if running {
                    ItemStatus::Running
                } else {
                    ItemStatus::Done
                },
                agent: None,
                payload: ItemPayload::Subagent {
                    agent_id: r.id.clone(),
                    name,
                    parent: Some(parent_id.to_string()),
                    state: if running {
                        SubagentState::Running
                    } else {
                        SubagentState::Done
                    },
                    summary,
                    tools: r.step_count.max(0) as u32,
                    started_at: r.modified_ms,
                    ended_at: (!running).then_some(r.modified_ms),
                },
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn transcript_lines_become_user_reasoning_assistant_and_tool_items() {
        let lines = vec![
            json!({"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-11-26T07:21:13Z",
                   "content":"<USER_REQUEST>\nhello there\n</USER_REQUEST>\n<ADDITIONAL_METADATA>x</ADDITIONAL_METADATA>"}),
            json!({"step_index":1,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-11-26T07:21:14Z",
                   "thinking":"plan it","content":"Working on it",
                   "tool_calls":[{"name":"update_focus","args":{}},
                                 {"name":"run_command","args":{"CommandLine":"\"ls -la\""}}]}),
            json!({"step_index":2,"type":"GENERIC","status":"DONE","created_at":"2026-11-26T07:21:15Z","content":"total 0"}),
            json!({"step_index":3,"type":"SYSTEM_MESSAGE","status":"DONE","content":"ignored"}),
        ];
        let items = transcript_items(&lines, "conv", None);
        assert_eq!(items.len(), 4);
        assert!(
            matches!(&items[0].payload, ItemPayload::User { text, .. } if text == "hello there")
        );
        assert!(matches!(&items[1].payload, ItemPayload::Reasoning { text } if text == "plan it"));
        assert!(
            matches!(&items[2].payload, ItemPayload::Assistant { text } if text == "Working on it")
        );
        match &items[3].payload {
            ItemPayload::Tool {
                name,
                target,
                output,
                ..
            } => {
                assert_eq!(name, "run_command");
                assert_eq!(target, "ls -la");
                assert_eq!(output.as_ref().unwrap().text, "total 0");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(items[0].ts, 1_795_677_673_000);
        // Stable ids: parsing twice gives the same ids.
        let again = transcript_items(&lines, "conv", None);
        assert_eq!(items[3].id, again[3].id);
    }

    #[test]
    fn summary_rows_from_a_desktop_db_report_busy_parents() {
        let dir = std::env::temp_dir().join(format!("rdhub-agy-sum-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("conversation_summaries.db");
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TABLE conversation_summaries (conversation_id text PRIMARY KEY, title text NOT NULL DEFAULT '', \
             step_count integer NOT NULL DEFAULT 0, last_modified_time datetime NOT NULL, workspace_uris text NOT NULL, \
             status text NOT NULL DEFAULT '', parent_conversation_id text NOT NULL DEFAULT '', \
             not_fully_idle numeric NOT NULL DEFAULT false, app_data_dir text NOT NULL DEFAULT '', agent_name text NOT NULL DEFAULT '');
             INSERT INTO conversation_summaries VALUES ('p1','Parent',10,'2026-12-02 08:39:06+00:00','[]','CASCADE_RUN_STATUS_IDLE','',1,'antigravity','');
             INSERT INTO conversation_summaries VALUES ('c1','',5,'2026-12-02 08:45:55+00:00','[]','CASCADE_RUN_STATUS_RUNNING','p1',1,'antigravity','self');
             INSERT INTO conversation_summaries VALUES ('i1','Idle',3,'2026-12-01 08:00:00+00:00','[]','CASCADE_RUN_STATUS_IDLE','',0,'antigravity','');",
        )
        .unwrap();
        drop(conn);
        let busy = read_summaries(
            std::slice::from_ref(&db),
            "status LIKE '%RUNNING' OR COALESCE(not_fully_idle, 0) != 0",
            &[],
            50,
        );
        let ids: Vec<&str> = busy.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(ids, vec!["c1", "p1"]);
        assert!(busy.iter().all(AgySummary::is_busy));
        let one = read_summaries(
            std::slice::from_ref(&db),
            "conversation_id = ?1",
            &["i1"],
            1,
        );
        assert_eq!(one[0].app_data_dir, DESKTOP_APP_DATA_DIR);
        assert!(!one[0].is_busy());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_presence_lock_file_is_not_a_live_session() {
        let dir = std::env::temp_dir().join(format!("rdhub-agy-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("abc.lock");
        std::fs::write(&p, b"").unwrap();
        assert!(!presence_lock_held(&p));
        let holder = std::fs::File::open(&p).unwrap();
        holder.lock().unwrap();
        assert!(presence_lock_held(&p));
        holder.unlock().unwrap();
        assert!(!presence_lock_held(&p.with_extension("missing")));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
