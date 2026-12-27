//! Reads WorkBuddy's own session records: `~/.workbuddy/projects/<cwd slug>/<session id>.jsonl`.
//!
//! One JSON object per line. The shapes are OpenAI-Agents-style items, not Claude's transcript:
//! `message` (user/assistant), `reasoning`, `function_call`, `function_call_result`, titles
//! (`custom-title`, `ai-title`, `topic`), `context-usage`, and bookkeeping this module skips.

use crate::classify::classify_tool;
use crate::common::{
    EXTERNAL_ACTIVITY_WINDOW, IncrementalJsonlCursor, file_mtime_ms, input_target,
    is_file_recently_modified, read_jsonl_or_zstd, read_jsonl_or_zstd_head, stable_id,
};
use crate::tool_results::split_tool_result;
use crate::watch::WatchEmitter;
use crate::{AdapterEvent, AdapterResult, NativeSessionMeta};
use hub_proto::{Item, ItemPayload, ItemStatus, NormMode, SessionConfig, UserVia};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

const HEAD_LINES: usize = 128;
const TAIL_BYTES: u64 = 256 * 1024;
/// Calls closed without a result that a late result may still complete.
const SETTLED_CALLS_MAX: usize = 256;

fn str_at<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn record_type(v: &Value) -> &str {
    v.get("type").and_then(Value::as_str).unwrap_or("")
}

fn is_message(v: &Value, role: &str) -> bool {
    record_type(v) == "message" && v.get("role").and_then(Value::as_str) == Some(role)
}

fn record_ts(v: &Value) -> Option<i64> {
    v.get("timestamp")
        .and_then(Value::as_i64)
        .filter(|t| *t > 0)
}

/// Joins the text parts of a `content` / `rawContent` value.
fn joined_text(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// Removes every `<tag ...>...</tag>` block.
fn strip_blocks(text: &str, tag: &str) -> String {
    let (open, close) = (format!("<{tag}"), format!("</{tag}>"));
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(&open) {
        let boundary = rest[start + open.len()..].chars().next();
        let is_tag = boundary.is_none_or(|c| c == '>' || c.is_whitespace());
        let Some(end) = rest[start..].find(&close).filter(|_| is_tag) else {
            let keep = start + open.len();
            out.push_str(&rest[..keep]);
            rest = &rest[keep..];
            continue;
        };
        out.push_str(&rest[..start]);
        rest = &rest[start + end + close.len()..];
    }
    out.push_str(rest);
    out
}

/// What the user typed: WorkBuddy wraps it in `<user_query>` and puts injected context in
/// `<system-reminder>` blocks around it.
fn user_text(v: &Value) -> Option<String> {
    if v.pointer("/providerData/isMeta").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let content = v.get("content");
    let text = strip_blocks(&joined_text(content), "system-reminder");
    let typed = match (text.find("<user_query>"), text.rfind("</user_query>")) {
        (Some(a), Some(b)) if a + "<user_query>".len() <= b => &text[a + "<user_query>".len()..b],
        _ => text.as_str(),
    };
    let typed = typed.trim();
    if !typed.is_empty() {
        return Some(typed.to_string());
    }
    let has_image = content.and_then(Value::as_array).is_some_and(|parts| {
        parts
            .iter()
            .any(|p| p.get("type").and_then(Value::as_str) == Some("input_image"))
    });
    has_image.then(|| "[image]".to_string())
}

fn assistant_model(v: &Value) -> Option<String> {
    if !is_message(v, "assistant") {
        return None;
    }
    let p = v.get("providerData")?;
    str_at(p, "requestModelId")
        .or_else(|| str_at(p, "model"))
        .filter(|m| *m != "unknown")
        .map(ToString::to_string)
}

/// Tokens in the context after this record, when it says so.
fn context_tokens(v: &Value) -> Option<u64> {
    let n = match record_type(v) {
        "context-usage" => v.get("contextTokens").and_then(Value::as_u64)?,
        "message" => {
            // `prompt_tokens` already contains the cached part.
            let u = v.pointer("/providerData/rawUsage")?;
            let get = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
            get("prompt_tokens") + get("completion_tokens")
        }
        _ => return None,
    };
    (n > 0).then_some(n)
}

/// Records in the last [`TAIL_BYTES`] of the file (a first, cut line is dropped).
fn read_tail(path: &Path) -> Vec<Value> {
    let read = || -> std::io::Result<(Vec<u8>, bool)> {
        let mut f = std::fs::File::open(path)?;
        let len = f.metadata()?.len();
        let start = len.saturating_sub(TAIL_BYTES);
        f.seek(SeekFrom::Start(start))?;
        let mut buf = Vec::with_capacity((len - start) as usize);
        f.read_to_end(&mut buf)?;
        Ok((buf, start > 0))
    };
    let Ok((buf, cut)) = read() else {
        return Vec::new();
    };
    String::from_utf8_lossy(&buf)
        .lines()
        .skip(usize::from(cut))
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

pub fn session_meta(path: &Path) -> Option<NativeSessionMeta> {
    let native_id = path.file_stem()?.to_str()?.to_string();
    let head = read_jsonl_or_zstd_head(path, HEAD_LINES).ok()?;
    let tail = read_tail(path);
    let both = || head.iter().chain(tail.iter());

    // The slug of the parent directory cannot be decoded, so a record must name the cwd.
    let cwd = both().find_map(|v| str_at(v, "cwd")).map(PathBuf::from)?;
    let last_title = |ty: &str, key: &str| {
        both()
            .filter(|v| record_type(v) == ty)
            .filter_map(|v| str_at(v, key))
            .next_back()
            .map(ToString::to_string)
    };
    let title = last_title("custom-title", "customTitle")
        .or_else(|| last_title("ai-title", "aiTitle"))
        .or_else(|| last_title("topic", "topic"))
        .or_else(|| {
            head.iter()
                .filter(|v| is_message(v, "user"))
                .find_map(user_text)
                .map(|t| t.chars().take(60).collect())
        });
    let turn_count = head
        .iter()
        .filter(|v| is_message(v, "user") && user_text(v).is_some())
        .count() as u32;
    let mtime = file_mtime_ms(path);
    let created_at = head.iter().find_map(record_ts).unwrap_or(mtime);
    let updated_at = both()
        .filter(|v| record_type(v) == "message")
        .filter_map(record_ts)
        .max()
        .unwrap_or(mtime)
        .max(created_at);
    Some(NativeSessionMeta {
        native_id,
        cwd,
        title,
        created_at,
        updated_at,
        turn_count,
        config: SessionConfig {
            model: both().filter_map(assistant_model).next_back(),
            effort: None,
            // The records do not name the permission mode.
            mode: "default".to_string(),
            norm: NormMode::Ask,
            fast: None,
        },
        archived: false,
        app: Some(hub_proto::HarnessApp::Desktop),
    })
}

/// Latest `(model, context tokens)` recorded in a session.
pub fn last_usage(path: &Path) -> Option<(Option<String>, u64)> {
    let tail = read_tail(path);
    let used = tail.iter().rev().find_map(context_tokens)?;
    Some((tail.iter().rev().find_map(assistant_model), used))
}

pub fn history_items(path: &Path, native_id: &str) -> AdapterResult<Vec<Item>> {
    let mut parser = HistoryParser::new(native_id);
    let mut items: Vec<Item> = Vec::new();
    let mut pos: HashMap<String, usize> = HashMap::new();
    let mut put = |item: Item| match pos.get(&item.id) {
        Some(&i) => items[i] = item,
        None => {
            pos.insert(item.id.clone(), items.len());
            items.push(item);
        }
    };
    for v in read_jsonl_or_zstd(path)? {
        parser.push(&v).into_iter().for_each(&mut put);
    }
    parser.close_open_tools().into_iter().for_each(&mut put);
    Ok(items)
}

/// Turns records into items one at a time. A later version of an item reuses its id and `seq`.
struct HistoryParser {
    native_id: String,
    line: usize,
    seq: u64,
    turn: u32,
    last_ts: i64,
    open_tools: HashMap<String, Item>,
    settled_tools: HashMap<String, Item>,
}

impl HistoryParser {
    fn new(native_id: &str) -> Self {
        Self {
            native_id: native_id.to_string(),
            line: 0,
            seq: 0,
            turn: 0,
            last_ts: 0,
            open_tools: HashMap::new(),
            settled_tools: HashMap::new(),
        }
    }

    fn item(&mut self, id: String, status: ItemStatus, payload: ItemPayload) -> Item {
        self.seq += 1;
        Item {
            id,
            turn: format!("turn_{}", self.turn.max(1)),
            seq: self.seq,
            ts: self.last_ts,
            status,
            agent: None,
            payload,
        }
    }

    fn text_id(&self, v: &Value) -> String {
        let key = str_at(v, "id").map_or_else(|| format!("line{}", self.line), str::to_string);
        stable_id("wb", &format!("{}:{key}", self.native_id))
    }

    /// Ends every call still waiting for a result.
    fn close_open_tools(&mut self) -> Vec<Item> {
        let mut closed: Vec<Item> = Vec::with_capacity(self.open_tools.len());
        for (id, mut item) in self.open_tools.drain() {
            item.status = ItemStatus::Done;
            if self.settled_tools.len() < SETTLED_CALLS_MAX {
                self.settled_tools.insert(id, item.clone());
            }
            closed.push(item);
        }
        closed.sort_by_key(|i| i.seq);
        closed
    }

    fn push(&mut self, v: &Value) -> Vec<Item> {
        self.line += 1;
        if let Some(ts) = record_ts(v) {
            self.last_ts = ts;
        }
        match record_type(v) {
            "message" if is_message(v, "user") => {
                let Some(text) = user_text(v) else {
                    return Vec::new();
                };
                let mut out = self.close_open_tools();
                self.turn += 1;
                let id = self.text_id(v);
                out.push(self.item(
                    id,
                    ItemStatus::Done,
                    ItemPayload::User {
                        text,
                        attachments: Vec::new(),
                        refs: Vec::new(),
                        via: UserVia::Desktop,
                        device: None,
                    },
                ));
                out
            }
            "message" if is_message(v, "assistant") => {
                let text = joined_text(v.get("content"));
                self.text_item(v, text, |text| ItemPayload::Assistant { text })
            }
            "reasoning" => {
                let mut text = joined_text(v.get("rawContent"));
                if text.trim().is_empty() {
                    text = joined_text(v.get("content"));
                }
                self.text_item(v, text, |text| ItemPayload::Reasoning { text })
            }
            "function_call" => self.tool_call(v),
            "function_call_result" | "function_call_output" => self.tool_result(v),
            _ => Vec::new(),
        }
    }

    fn text_item(
        &mut self,
        v: &Value,
        text: String,
        payload: impl FnOnce(String) -> ItemPayload,
    ) -> Vec<Item> {
        if text.trim().is_empty() {
            return Vec::new();
        }
        let id = self.text_id(v);
        vec![self.item(id, ItemStatus::Done, payload(text))]
    }

    fn tool_call(&mut self, v: &Value) -> Vec<Item> {
        let Some(call_id) = str_at(v, "callId").or_else(|| str_at(v, "id")) else {
            return Vec::new();
        };
        if self.open_tools.contains_key(call_id) {
            return Vec::new();
        }
        let call_id = call_id.to_string();
        let name = str_at(v, "name").unwrap_or("tool").to_string();
        let item = self.new_tool(&call_id, name, &call_arguments(v));
        self.open_tools.insert(call_id, item.clone());
        vec![item]
    }

    fn new_tool(&mut self, call_id: &str, name: String, args: &Value) -> Item {
        let class = classify_tool(&name, None);
        self.item(
            call_id.to_string(),
            ItemStatus::Running,
            ItemPayload::Tool {
                category: class.category,
                name,
                verb_key: class.verb_key.to_string(),
                target: input_target(args).unwrap_or_default(),
                output: None,
                stats: None,
                images: None,
            },
        )
    }

    fn tool_result(&mut self, v: &Value) -> Vec<Item> {
        let Some(call_id) = str_at(v, "callId").map(ToString::to_string) else {
            return Vec::new();
        };
        let known = self
            .open_tools
            .remove(&call_id)
            .or_else(|| self.settled_tools.remove(&call_id));
        let mut item = match known {
            Some(i) => i,
            // Its call was lost (a compacted record): the result still names the tool.
            None => {
                let name = str_at(v, "name").unwrap_or("tool").to_string();
                self.new_tool(&call_id, name, &Value::Null)
            }
        };
        let split = split_tool_result(&result_content(v.get("output")));
        let raw_error = v
            .pointer("/providerData/toolResult/rawResponse/is_error")
            .and_then(Value::as_bool)
            == Some(true);
        let status = str_at(v, "status").unwrap_or("completed");
        item.status = if status == "in_progress" {
            ItemStatus::Running
        } else if split.is_error || raw_error || status == "incomplete" {
            ItemStatus::Failed
        } else {
            ItemStatus::Done
        };
        if let ItemPayload::Tool { output, images, .. } = &mut item.payload {
            *output = split.output;
            *images = split.images;
        }
        if item.status == ItemStatus::Running {
            self.open_tools.insert(call_id, item.clone());
        }
        vec![item]
    }
}

/// `arguments` is a JSON string; anything else is taken as it is.
fn call_arguments(v: &Value) -> Value {
    match v.get("arguments") {
        Some(Value::String(s)) => serde_json::from_str(s).unwrap_or(Value::Null),
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

/// Turns the engine's `{type:"image", image:{data, mediaType}}` output into the MCP shape
/// [`split_tool_result`] knows; every other shape passes through.
fn result_content(output: Option<&Value>) -> Value {
    let Some(output) = output else {
        return Value::Null;
    };
    if let Some(data) = output.pointer("/image/data").and_then(Value::as_str) {
        let mime = output
            .pointer("/image/mediaType")
            .and_then(Value::as_str)
            .unwrap_or("image/png");
        return json!([{ "type": "image", "data": data, "mimeType": mime }]);
    }
    output.clone()
}

/// Spectate state for one session file: reads only what was appended since the last poll.
pub(crate) struct SessionWatch {
    path: PathBuf,
    native_id: String,
    cursor: IncrementalJsonlCursor,
    parser: HistoryParser,
    emitter: WatchEmitter,
    primed: bool,
}

impl SessionWatch {
    pub(crate) fn new(path: PathBuf, native_id: &str) -> Self {
        Self {
            cursor: IncrementalJsonlCursor::new(path.clone()),
            path,
            native_id: native_id.to_string(),
            parser: HistoryParser::new(native_id),
            emitter: WatchEmitter::new(),
            primed: false,
        }
    }

    pub(crate) fn poll(&mut self) -> Vec<AdapterEvent> {
        let first = !std::mem::replace(&mut self.primed, true);
        let mut batch: Vec<Item> = Vec::new();
        if let Ok((values, was_reset)) = self.cursor.poll_new_values() {
            if was_reset {
                self.parser = HistoryParser::new(&self.native_id);
                self.emitter.clear();
            }
            for v in &values {
                batch.extend(self.parser.push(v));
            }
        }
        // Opening an idle session: a call left without a result is not still running.
        if first && !is_file_recently_modified(&self.path, EXTERNAL_ACTIVITY_WINDOW) {
            batch.extend(self.parser.close_open_tools());
        }
        // Only the latest version of an item read twice in one poll matters.
        let last: HashMap<String, usize> = batch
            .iter()
            .enumerate()
            .map(|(i, it)| (it.id.clone(), i))
            .collect();
        batch
            .into_iter()
            .enumerate()
            .filter(|(i, it)| last.get(&it.id) == Some(i))
            .filter_map(|(_, it)| self.emitter.event_for(it))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_wrappers_around_the_typed_text() {
        let v = json!({"type":"message","role":"user","content":[
            {"type":"input_text","text":"<system-reminder>\n<memory>x</memory>\n</system-reminder>\n<user_query>fix the build</user_query>"},
            {"type":"input_text","text":"<system-reminder>time</system-reminder>"}]});
        assert_eq!(user_text(&v).as_deref(), Some("fix the build"));
        let meta = json!({"type":"message","role":"user","providerData":{"isMeta":true},
            "content":[{"type":"input_text","text":"notification"}]});
        assert_eq!(user_text(&meta), None);
        let plain = json!({"type":"message","role":"user","content":"a <system-reminders> b"});
        assert_eq!(user_text(&plain).as_deref(), Some("a <system-reminders> b"));
    }

    #[test]
    fn parser_survives_odd_records() {
        let mut p = HistoryParser::new("s");
        for v in [
            json!(null),
            json!({}),
            json!({"type":"function_call"}),
            json!({"type":"function_call_result"}),
            json!({"type":"message","role":"assistant"}),
            json!({"type":"reasoning","rawContent":5}),
        ] {
            assert!(p.push(&v).is_empty(), "{v}");
        }
        // Unparsable arguments and a result without its call still show up.
        assert_eq!(
            p.push(&json!({"type":"function_call","callId":"c","name":"Bash","arguments":"{oops"}))
                .len(),
            1
        );
        let orphan = p.push(
            &json!({"type":"function_call_result","callId":"z","name":"Read",
            "status":"incomplete","output":"no such file"}),
        );
        assert_eq!(orphan[0].status, ItemStatus::Failed);
    }
}
