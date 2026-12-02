use hub_proto::ToolCategory;

/// Shared tool name classification across all adapters (04-adapters.md section 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolClassification {
    pub category: ToolCategory,
    pub verb_key: &'static str,
}

pub fn classify_tool(native_name: &str, context_hint: Option<&str>) -> ToolClassification {
    let lower = native_name.trim().to_ascii_lowercase();
    let hint_lower = context_hint.map(|s| s.to_ascii_lowercase());

    if let Some(ref hint) = hint_lower {
        if hint.contains("browser") || hint.contains("playwright") || hint.contains("chrome") {
            return ToolClassification {
                category: ToolCategory::Browser,
                verb_key: "tool.browser",
            };
        }
        // `cua` = Codex's computer-use agent (`mcp__cua_repl` namespace, tool `js`).
        if hint.contains("computer")
            || hint.contains("desktop")
            || hint.contains("screen")
            || hint.contains("cua")
        {
            return ToolClassification {
                category: ToolCategory::Computer,
                verb_key: "tool.computer",
            };
        }
        // Codex multi-agent tools (`collaboration` namespace).
        if hint == "collaboration" && matches!(lower.as_str(), "spawn_agent" | "followup_task") {
            return ToolClassification {
                category: ToolCategory::Task,
                verb_key: "tool.task",
            };
        }
    }

    if lower.starts_with("mcp__") || lower.starts_with("mcp:") {
        if lower.contains("browser") || lower.contains("playwright") || lower.contains("puppeteer")
        {
            return ToolClassification {
                category: ToolCategory::Browser,
                verb_key: "tool.browser",
            };
        }
        if lower.contains("computer") || lower.contains("desktop") || lower.contains("__cua") {
            return ToolClassification {
                category: ToolCategory::Computer,
                verb_key: "tool.computer",
            };
        }
        return ToolClassification {
            category: ToolCategory::Mcp,
            verb_key: "tool.mcp",
        };
    }

    match lower.as_str() {
        "view_image" | "viewimage" => ToolClassification {
            category: ToolCategory::Read,
            verb_key: "tool.view_image",
        },
        "read" | "read_file" | "readfile" | "view_file" | "viewfile" | "cat" => {
            ToolClassification {
                category: ToolCategory::Read,
                verb_key: "tool.read",
            }
        }
        "grep" | "glob" | "search" | "grep_search" | "find_by_name" | "ripgrep" | "find" => {
            ToolClassification {
                category: ToolCategory::Search,
                verb_key: "tool.search",
            }
        }
        "edit"
        | "multiedit"
        | "write"
        | "write_file"
        | "edit_file"
        | "notebookedit"
        | "filechange"
        | "apply_patch"
        | "replace_file_content" => ToolClassification {
            category: ToolCategory::Edit,
            verb_key: "tool.edit",
        },
        "bash" | "shell" | "exec" | "execute" | "commandexecution" | "run_command" | "terminal" => {
            ToolClassification {
                category: ToolCategory::Command,
                verb_key: "tool.run",
            }
        }
        "webfetch" | "websearch" | "web_search" | "search_web" | "fetch" | "read_url" => {
            ToolClassification {
                category: ToolCategory::Web,
                verb_key: "tool.web",
            }
        }
        "task" | "agent" | "subagent" | "invoke_subagent" => ToolClassification {
            category: ToolCategory::Task,
            verb_key: "tool.task",
        },
        _ => ToolClassification {
            category: ToolCategory::Other,
            verb_key: "tool.other",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_known_and_unknown_tools() {
        assert_eq!(classify_tool("Read", None).category, ToolCategory::Read);
        assert_eq!(classify_tool("Grep", None).category, ToolCategory::Search);
        assert_eq!(classify_tool("Edit", None).category, ToolCategory::Edit);
        assert_eq!(classify_tool("Bash", None).category, ToolCategory::Command);
        assert_eq!(classify_tool("WebSearch", None).category, ToolCategory::Web);
        assert_eq!(
            classify_tool("mcp__playwright__click", None).category,
            ToolCategory::Browser
        );
        assert_eq!(
            classify_tool("mcp__github__list_prs", None).category,
            ToolCategory::Mcp
        );
        assert_eq!(
            classify_tool("custom_tool", Some("desktop control")).category,
            ToolCategory::Computer
        );
        assert_eq!(
            classify_tool("js", Some("mcp__cua_repl")).category,
            ToolCategory::Computer
        );
        assert_eq!(
            classify_tool("mcp__cua_repl__js", None).category,
            ToolCategory::Computer
        );
        assert_eq!(
            classify_tool("spawn_agent", Some("collaboration")).category,
            ToolCategory::Task
        );
        assert_eq!(
            classify_tool("totally_unknown", None).category,
            ToolCategory::Other
        );
    }
}
