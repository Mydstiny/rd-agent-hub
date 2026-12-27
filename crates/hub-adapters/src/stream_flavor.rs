//! What differs between the CLIs that speak Claude Code's stream-json protocol.
//!
//! WorkBuddy's bundled CLI (`codebuddy`) emits the same frames as `claude -p --output-format
//! stream-json`, but answers, settings and errors have their own shapes. The live session and
//! reader in `claude.rs` stay shared and ask the flavor for those shapes.

use hub_proto::{QuestionPrompt, TurnStatus};
use serde_json::{Map, Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamFlavor {
    Claude,
    WorkBuddy,
}

/// What WorkBuddy says in the model's place when the user presses stop.
const WORKBUDDY_STOP_LINE: &str = "Interrupted by user";

impl StreamFlavor {
    /// An `assistant` frame that only says that the user pressed stop.
    pub(crate) fn is_stop_line(self, msg: &Value) -> bool {
        self == Self::WorkBuddy
            && msg
                .pointer("/message/content")
                .and_then(Value::as_array)
                .is_some_and(|blocks| {
                    blocks.len() == 1
                        && blocks[0].get("text").and_then(Value::as_str).map(str::trim)
                            == Some(WORKBUDDY_STOP_LINE)
                })
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::WorkBuddy => "workbuddy",
        }
    }

    /// WorkBuddy's handlers look the session up by id and fail without one before the first turn.
    pub(crate) fn control_request(self, mut request: Value, session_id: &str) -> Value {
        if self == Self::WorkBuddy
            && let Some(obj) = request.as_object_mut()
        {
            obj.insert("session_id".to_string(), json!(session_id));
        }
        request
    }

    /// Whether an approval may carry permission updates for the rest of the turn.
    /// WorkBuddy reads only `allowed`, `reason`, `interrupt` and `updatedInput`.
    pub(crate) fn turn_scoped_approval(self) -> bool {
        self == Self::Claude
    }

    pub(crate) fn allow(self, updated_input: Value, updated_permissions: Vec<Value>) -> Value {
        match self {
            Self::Claude => {
                let mut v = json!({ "behavior": "allow", "updatedInput": updated_input });
                if !updated_permissions.is_empty() {
                    v["updatedPermissions"] = Value::Array(updated_permissions);
                }
                v
            }
            Self::WorkBuddy => json!({ "allowed": true, "updatedInput": updated_input }),
        }
    }

    pub(crate) fn deny(self, note: Option<String>) -> Value {
        match self {
            Self::Claude => json!({
                "behavior": "deny",
                "message": note.unwrap_or_else(|| "Denied by user".to_string()),
            }),
            // The CLI ignores a denial whose reason starts with words such as "cancelled", so the
            // user's own note never goes first.
            Self::WorkBuddy => json!({
                "allowed": false,
                "reason": match note.filter(|n| !n.trim().is_empty()) {
                    Some(n) => format!("Denied by user: {n}"),
                    None => "Denied by user".to_string(),
                },
            }),
        }
    }

    /// WorkBuddy keys the answers of `AskUserQuestion` by the question text.
    pub(crate) fn question_prompts(self, mut prompts: Vec<QuestionPrompt>) -> Vec<QuestionPrompt> {
        if self == Self::WorkBuddy {
            for q in &mut prompts {
                if !q.text.is_empty() {
                    q.id = q.text.clone();
                }
            }
        }
        prompts
    }

    /// Control request that changes reasoning effort / fast mode on a running session.
    pub(crate) fn settings_request(
        self,
        effort: Option<&str>,
        fast: Option<bool>,
    ) -> Option<Value> {
        let mut settings = Map::new();
        match self {
            Self::Claude => {
                if let Some(e) = effort {
                    settings.insert("effortLevel".to_string(), json!(e));
                }
                if let Some(f) = fast {
                    settings.insert("fastMode".to_string(), json!(f));
                }
            }
            Self::WorkBuddy => {
                if let Some(e) = effort {
                    settings.insert("reasoningEffort".to_string(), json!(e));
                }
            }
        }
        if settings.is_empty() {
            return None;
        }
        Some(match self {
            Self::Claude => json!({ "subtype": "apply_flag_settings", "settings": settings }),
            Self::WorkBuddy => json!({ "subtype": "set_config", "config": settings }),
        })
    }

    /// `set_config` answers "success" even when it refused a key; the refusal is in `errors`.
    pub(crate) fn settings_error(self, reply: &Value) -> Option<String> {
        if self != Self::WorkBuddy {
            return None;
        }
        reply
            .get("errors")
            .and_then(Value::as_object)
            .and_then(|m| m.values().find_map(Value::as_str))
            .map(ToString::to_string)
    }

    /// Context tokens of one model call. WorkBuddy's `input_tokens` already contains cache reads.
    pub(crate) fn usage_tokens(self, usage: &Value) -> u64 {
        match self {
            Self::Claude => crate::claude::parse_claude_usage_tokens(usage),
            Self::WorkBuddy => ["input_tokens", "output_tokens"]
                .iter()
                .filter_map(|k| usage.get(*k).and_then(Value::as_u64))
                .sum(),
        }
    }

    /// Largest PDF sent inside the message; a bigger one goes as a path. WorkBuddy's CLI is not
    /// known to take documents. (The Messages API takes 32 MB per request, base64 adds a third.)
    pub(crate) fn max_inline_pdf_bytes(self) -> u64 {
        match self {
            Self::Claude => 20 * 1024 * 1024,
            Self::WorkBuddy => 0,
        }
    }

    /// How a `result` frame came out. `stop_requested`: the user pressed stop. Neither CLI has a
    /// subtype for that: Claude Code reports `error_during_execution`, WorkBuddy a success; both
    /// (Claude Code in newer versions) add `terminal_reason: "aborted_*"`, but WorkBuddy not always: then only its
    /// words tell a stop from an answer (see also `is_stop_line`).
    pub(crate) fn turn_status(self, result: &Value, stop_requested: bool) -> TurnStatus {
        let text = |k: &str| result.get(k).and_then(Value::as_str).unwrap_or("");
        let subtype = text("subtype");
        if text("terminal_reason").starts_with("aborted")
            || subtype == "interrupted"
            || (stop_requested && subtype == "error_during_execution")
            || (self == Self::WorkBuddy && stop_requested && text("result") == WORKBUDDY_STOP_LINE)
        {
            TurnStatus::Interrupted
        } else if result.get("is_error").and_then(Value::as_bool) == Some(true)
            || subtype.starts_with("error")
        {
            TurnStatus::Failed
        } else {
            TurnStatus::Completed
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workbuddy_answers_use_its_own_shape() {
        let f = StreamFlavor::WorkBuddy;
        assert_eq!(
            f.allow(json!({"command":"ls"}), vec![json!({"type":"addRules"})]),
            json!({"allowed": true, "updatedInput": {"command":"ls"}})
        );
        // "cancelled ..." at the start would be ignored by the CLI and leave the tool waiting.
        assert_eq!(
            f.deny(Some("cancelled, use rg".into()))["reason"],
            "Denied by user: cancelled, use rg"
        );
        assert_eq!(
            f.settings_error(&json!({"updated":{},"errors":{"reasoningEffort":"bad"}})),
            Some("bad".to_string())
        );
        assert!(f.settings_request(None, Some(true)).is_none());
    }

    #[test]
    fn claude_answers_are_unchanged() {
        let f = StreamFlavor::Claude;
        assert_eq!(
            f.allow(json!({}), Vec::new()),
            json!({"behavior":"allow","updatedInput":{}})
        );
        assert_eq!(
            f.deny(None),
            json!({"behavior":"deny","message":"Denied by user"})
        );
        assert_eq!(
            f.settings_request(Some("high"), Some(true)),
            Some(json!({"subtype":"apply_flag_settings",
                "settings":{"effortLevel":"high","fastMode":true}}))
        );
        assert_eq!(
            f.control_request(json!({"subtype":"interrupt"}), "s"),
            json!({"subtype":"interrupt"})
        );
    }

    #[test]
    fn result_status_and_error() {
        let f = StreamFlavor::WorkBuddy;
        assert_eq!(
            f.turn_status(
                &json!({"subtype":"success","terminal_reason":"aborted_tools"}),
                false
            ),
            TurnStatus::Interrupted
        );
        let failed = json!({"subtype":"error_during_execution","is_error":true,"errors":["boom"]});
        for f in [StreamFlavor::Claude, StreamFlavor::WorkBuddy] {
            assert_eq!(f.turn_status(&failed, false), TurnStatus::Failed);
            assert_eq!(f.turn_status(&failed, true), TurnStatus::Interrupted);
        }
        assert_eq!(
            f.usage_tokens(
                &json!({"input_tokens":10,"output_tokens":2,"cache_read_input_tokens":8})
            ),
            12
        );
    }
}
