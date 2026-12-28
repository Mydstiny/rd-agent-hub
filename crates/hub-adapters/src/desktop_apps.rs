//! The engines' desktop apps: whether one is on this computer, and the engine program it ships with.
//!
//! ChatGPT, Claude and DeepSeek Harness carry a full copy of their command line engine. It shares the command line's
//! records and sign-in, so a computer with only the desktop app can be used without installing more.
//! Nothing here opens a desktop app's own login.

use hub_proto::HarnessId;
use std::path::{Path, PathBuf};

/// Whether the engine's desktop app is installed.
pub fn is_installed(id: HarnessId) -> bool {
    bundled_engine(id).is_some() || app_paths(id).iter().any(|p| p.exists())
}

/// The engine program inside the desktop app, for the apps that carry one.
pub fn bundled_engine(id: HarnessId) -> Option<PathBuf> {
    match id {
        HarnessId::Codex => app_paths(id)
            .iter()
            .flat_map(|app| {
                let res = app.join("Contents/Resources");
                [
                    res.join("codex-cli/CodexCLI.app/Contents/MacOS/codex"),
                    res.join("codex"),
                ]
            })
            .find(|p| p.is_file()),
        HarnessId::Claude => {
            newest_claude_engine(&dirs::data_dir()?.join("Claude").join("claude-code"))
        }
        HarnessId::Dsh => app_paths(id).iter().find_map(|app| dsh_engine_in(app)),
        _ => None,
    }
}

/// DeepSeek Harness ships its `dsh` command as a script that runs the app's own program. Installing
/// the app does not put it on PATH.
fn dsh_engine_in(app: &Path) -> Option<PathBuf> {
    let exe = app.join("Contents/Resources/runtime/cli/bin/dsh");
    exe.is_file().then_some(exe)
}

/// Files that are replaced when the engine's desktop app is installed or updated.
pub fn install_marks(id: HarnessId) -> Vec<PathBuf> {
    app_paths(id)
        .into_iter()
        .map(|app| {
            if cfg!(target_os = "macos") {
                app.join("Contents/Info.plist")
            } else {
                app
            }
        })
        .chain(bundled_engine(id))
        .collect()
}

fn app_paths(id: HarnessId) -> Vec<PathBuf> {
    let names: &[&str] = match id {
        HarnessId::Codex => &["ChatGPT", "Codex"],
        HarnessId::Claude => &["Claude"],
        HarnessId::Agy => &["Antigravity"],
        HarnessId::Workbuddy => &["WorkBuddy"],
        HarnessId::Dsh => &["DeepSeek Harness"],
        HarnessId::Pi | HarnessId::Echo => &[],
    };
    let mut out = Vec::new();
    for name in names {
        if cfg!(target_os = "macos") {
            out.push(PathBuf::from(format!("/Applications/{name}.app")));
            out.extend(dirs::home_dir().map(|h| h.join(format!("Applications/{name}.app"))));
        } else if cfg!(windows) {
            out.extend(
                dirs::data_local_dir()
                    .map(|d| d.join("Programs").join(name).join(format!("{name}.exe"))),
            );
        }
    }
    out
}

/// Claude's app keeps one folder per engine version, with the program one or two levels below it.
fn newest_claude_engine(root: &Path) -> Option<PathBuf> {
    let program = if cfg!(windows) {
        "claude.exe"
    } else {
        "claude.app/Contents/MacOS/claude"
    };
    let children = |dir: &Path| -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .map(|rd| rd.flatten().map(|e| e.path()).collect())
            .unwrap_or_default()
    };
    children(root)
        .into_iter()
        .filter_map(|dir| {
            let version = semver::Version::parse(dir.file_name()?.to_str()?).ok()?;
            let mut places = vec![dir.clone()];
            places.extend(children(&dir));
            let exe = places
                .into_iter()
                .map(|p| p.join(program))
                .filter(|p| p.is_file())
                .max_by_key(|p| p.metadata().and_then(|m| m.modified()).ok())?;
            Some((version, exe))
        })
        .max_by(|a, b| a.0.cmp(&b.0))
        .map(|(_, exe)| exe)
}

/// The link that opens a conversation in its desktop app; for apps without one, the app itself.
pub fn conversation_link(id: HarnessId, native_id: &str) -> Option<String> {
    if native_id.is_empty()
        || !native_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return None;
    }
    match id {
        HarnessId::Codex => Some(format!("codex://threads/{native_id}")),
        HarnessId::Claude => Some(format!("claude://resume?session={native_id}")),
        HarnessId::Workbuddy => Some(format!("workbuddy://chat/{native_id}")),
        HarnessId::Agy => Some("antigravity://open".to_string()),
        HarnessId::Pi | HarnessId::Dsh | HarnessId::Echo => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn picks_the_newest_bundled_claude() {
        let dir = std::env::temp_dir().join(format!("rd-desktop-apps-{}", std::process::id()));
        for place in ["2.1.9/abc", "2.1.358/2e9", "2.1.40", "notes/x"] {
            let bin = dir.join(place).join("claude.app/Contents/MacOS");
            std::fs::create_dir_all(&bin).unwrap();
            std::fs::write(bin.join("claude"), b"").unwrap();
        }
        std::fs::create_dir_all(dir.join("3.0.0")).unwrap();
        let found = newest_claude_engine(&dir).unwrap();
        assert!(found.starts_with(dir.join("2.1.358")), "{found:?}");
        assert_eq!(newest_claude_engine(&dir.join("none")), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn finds_the_dsh_command_inside_its_app() {
        assert!(
            app_paths(HarnessId::Dsh)
                .iter()
                .all(|p| p.to_string_lossy().contains("DeepSeek Harness"))
        );
        let app = std::env::temp_dir()
            .join(format!("rd-dsh-app-{}", std::process::id()))
            .join("DeepSeek Harness.app");
        let bin = app.join("Contents/Resources/runtime/cli/bin");
        std::fs::create_dir_all(&bin).unwrap();
        assert_eq!(dsh_engine_in(&app), None);
        std::fs::write(bin.join("dsh"), b"").unwrap();
        assert_eq!(dsh_engine_in(&app), Some(bin.join("dsh")));
        std::fs::remove_dir_all(app.parent().unwrap()).unwrap();
    }

    #[test]
    fn links_only_carry_plain_ids() {
        assert_eq!(
            conversation_link(HarnessId::Codex, "019a-b_c").as_deref(),
            Some("codex://threads/019a-b_c")
        );
        assert_eq!(conversation_link(HarnessId::Claude, "a&b=c"), None);
        assert_eq!(conversation_link(HarnessId::Claude, ""), None);
        assert_eq!(conversation_link(HarnessId::Dsh, "abc"), None);
    }
}
