//! Codex sessions are listed in full once; after that its index says what changed.

use hub_adapters::codex::CodexAdapter;
use hub_adapters::testing::fake_proc::{FakeProcessSpawner, FixtureStep};
use hub_adapters::{HarnessAdapter, ListQuery, NativeSessionMeta};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;

const HUB: usize = 500;

/// A scripted app-server. A request it does not expect gets no answer, and the listing would time out.
struct Script(Vec<FixtureStep>);

impl Script {
    fn new() -> Self {
        let mut s = Self(Vec::new());
        s.expect(json!({"method": "initialize"}));
        s.answer(json!({"result": {}}));
        s.expect(json!({"method": "initialized"}));
        s
    }
    fn expect(&mut self, expect: Value) {
        self.0.push(FixtureStep::In { expect });
    }
    fn answer(&mut self, mut line: Value) {
        line["jsonrpc"] = json!("2.0");
        line["id"] = json!("$last_id");
        self.0.push(FixtureStep::Out { line });
    }
    /// The next request asks the index and gets these rows.
    fn index(mut self, rows: &[Value]) -> Self {
        self.expect(json!({"method": "thread/list", "params": {"useStateDbOnly": true}}));
        self.answer(json!({"result": {"data": rows}}));
        self
    }
    /// The next request is a full listing.
    fn full(mut self, rows: &[Value]) -> Self {
        self.expect(json!({"method": "thread/list", "params": {"useStateDbOnly": "$absent"}}));
        self.answer(json!({"result": {"data": rows}}));
        self
    }
    fn adapter(self, home: &Path) -> CodexAdapter {
        adapter(vec![self], home)
    }
}

fn adapter(scripts: Vec<Script>, home: &Path) -> CodexAdapter {
    let scripts = scripts.into_iter().map(|s| s.0).collect();
    CodexAdapter::with_spawner(
        FakeProcessSpawner::from_multiple_scripts(scripts),
        PathBuf::from("/fake/codex"),
        Some(home.to_path_buf()),
    )
}

struct Home(PathBuf);

impl Home {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "rdhub-codex-listing-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn row(id: &str, cwd: &str, updated: i64, preview: &str) -> Value {
    json!({"id": id, "cwd": cwd, "createdAt": 1_000, "updatedAt": updated, "preview": preview,
           "source": "vscode", "path": format!("/nowhere/{id}.jsonl")})
}

async fn list(a: &CodexAdapter) -> Vec<NativeSessionMeta> {
    a.list_sessions(ListQuery {
        limit: HUB,
        ..ListQuery::default()
    })
    .await
    .unwrap()
    .items
}

fn ids(items: &[NativeSessionMeta]) -> Vec<&str> {
    items.iter().map(|m| m.native_id.as_str()).collect()
}

async fn minutes(n: u64) {
    tokio::time::sleep(Duration::from_secs(n * 60)).await;
}

#[tokio::test(start_paused = true)]
async fn known_threads_keep_their_folder_and_take_over_title_and_time() {
    let home = Home::new("known");
    let full = [row("a", "/new", 2_000, "hi"), row("b", "/b", 2_500, "yo")];
    // The index keeps a's old folder, and disagrees on b's time and preview for good.
    let index = [
        row("a", "/old", 2_000, "hi"),
        row("b", "/b", 9_000, "other"),
    ];
    let mut renamed = row("a", "/old", 3_000, "hi");
    renamed["name"] = json!("Port the parser");
    let a = Script::new()
        .full(&full)
        .index(&index)
        .index(&[renamed, index[1].clone()])
        .adapter(&home.0);

    let first = list(&a).await;
    assert_eq!(ids(&first), ["a", "b"]);
    assert_eq!(first[0].cwd, PathBuf::from("/new"));
    minutes(1).await;
    let later = list(&a).await;
    assert_eq!(ids(&later), ["a", "b"]);
    assert_eq!(later[0].cwd, PathBuf::from("/new"));
    assert_eq!(later[0].title.as_deref(), Some("Port the parser"));
    assert_eq!(later[0].updated_at, 3_000_000);
    // What only ever differed between the two is no news: it would flip with every full listing.
    assert_eq!(later[1].title.as_deref(), Some("yo"));
    assert_eq!(later[1].updated_at, 2_500_000);
}

#[tokio::test(start_paused = true)]
async fn left_out_threads_stay_out_without_another_full_listing() {
    let home = Home::new("left-out");
    let a_row = row("a", "/a", 2_000, "hi");
    let index = [a_row.clone(), row("ghost", "/a", 2_000, "gone")];
    let mut script = Script::new()
        .full(std::slice::from_ref(&a_row))
        .index(&index);
    for _ in 0..20 {
        script = script.index(&index);
    }
    // It changes: one full listing may look again, then it waits for the regular one.
    let changed = [a_row.clone(), row("ghost", "/a", 2_100, "gone")];
    script = script
        .index(&changed)
        .full(std::slice::from_ref(&a_row))
        .index(&changed);
    let changed = [a_row.clone(), row("ghost", "/a", 2_200, "gone")];
    let a = script.index(&changed).adapter(&home.0);
    for _ in 0..22 {
        assert_eq!(ids(&list(&a).await), ["a"]);
        minutes(1).await;
    }
    minutes(6).await;
    assert_eq!(ids(&list(&a).await), ["a"]);
}

#[tokio::test(start_paused = true)]
async fn a_new_thread_leads_to_one_full_listing_and_a_burst_waits() {
    let home = Home::new("new");
    let (r, n, m) = (
        row("a", "/a", 2_000, "hi"),
        row("n", "/right", 2_100, "new"),
        row("m", "/m", 2_200, "newer"),
    );
    let stale_n = row("n", "/wrong", 2_100, "new");
    let two = [r.clone(), n.clone()];
    let three = [r.clone(), stale_n.clone(), m.clone()];
    let a = Script::new()
        .full(std::slice::from_ref(&r))
        .index(std::slice::from_ref(&r))
        // n appears: listed in full in the same call, with the folder the full listing gives.
        .index(&[r.clone(), stale_n.clone()])
        .full(&two)
        .index(&[r.clone(), stale_n.clone()])
        // m a minute later is held back until five minutes have passed.
        .index(&three)
        .index(&three)
        .full(&[r.clone(), n.clone(), m.clone()])
        .index(&three)
        // a is gone: not shown, and too soon for another full listing.
        .index(&[stale_n, m.clone()])
        .adapter(&home.0);
    assert_eq!(ids(&list(&a).await), ["a"]);
    minutes(1).await;
    let items = list(&a).await;
    assert_eq!(ids(&items), ["a", "n"]);
    assert_eq!(items[1].cwd, PathBuf::from("/right"));
    minutes(1).await;
    assert_eq!(ids(&list(&a).await), ["a", "n"]);
    minutes(5).await;
    assert_eq!(ids(&list(&a).await), ["a", "n", "m"]);
    minutes(1).await;
    assert_eq!(ids(&list(&a).await), ["n", "m"]);
}

#[tokio::test(start_paused = true)]
async fn a_full_listing_after_half_an_hour_and_after_a_restart() {
    let home = Home::new("again");
    let auth = home.0.join("auth.json");
    std::fs::write(&auth, "{}").unwrap();
    let old = [row("a", "/old", 2_000, "hi")];
    let moved = [row("a", "/moved", 2_000, "hi")];
    let first = Script::new()
        .full(&old)
        .index(&old)
        .index(&old)
        .index(&old)
        .full(&moved)
        .index(&old);
    let second = Script::new().full(&old).index(&old);
    let a = adapter(vec![first, second], &home.0);
    let cwd = |items: Vec<NativeSessionMeta>| items[0].cwd.clone();
    assert_eq!(cwd(list(&a).await), PathBuf::from("/old"));
    minutes(29).await;
    assert_eq!(cwd(list(&a).await), PathBuf::from("/old"));
    minutes(2).await;
    assert_eq!(cwd(list(&a).await), PathBuf::from("/moved"));
    // The user signs in to another account: a new app-server.
    let f = std::fs::File::options().write(true).open(&auth).unwrap();
    f.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .unwrap();
    assert_eq!(cwd(list(&a).await), PathBuf::from("/old"));
}

#[tokio::test(start_paused = true)]
async fn a_codex_without_the_parameter_is_asked_as_before() {
    let home = Home::new("refused");
    let mut script = Script::new().full(&[row("a", "/a", 2_000, "hi")]);
    script.expect(json!({"method": "thread/list", "params": {"useStateDbOnly": true}}));
    script.answer(json!({"error": {"code": -32600, "message": "unknown field useStateDbOnly"}}));
    // The next one is a full listing, page by page.
    script.expect(json!({"method": "thread/list", "params": {"useStateDbOnly": "$absent"}}));
    script
        .answer(json!({"result": {"data": [row("b", "/b", 2_000, "yo")], "nextCursor": "page2"}}));
    script.expect(json!({"method": "thread/list", "params": {"cursor": "page2"}}));
    script.answer(json!({"result": {"data": [row("c", "/c", 2_000, "yo")]}}));
    let a = script.adapter(&home.0);
    assert_eq!(ids(&list(&a).await), ["a"]);
    let page = a
        .list_sessions(ListQuery {
            limit: HUB,
            ..ListQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(ids(&page.items), ["b"]);
    let page = a
        .list_sessions(ListQuery {
            limit: HUB,
            cursor: page.next,
            ..ListQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(ids(&page.items), ["c"]);
}

#[tokio::test(start_paused = true)]
async fn a_codex_that_ignores_the_parameter_is_not_asked_twice() {
    let home = Home::new("ignored");
    let rows = [row("a", "/a", 2_000, "hi")];
    let mut script = Script::new();
    for _ in 0..2 {
        script.expect(json!({"method": "thread/list"}));
        script.0.push(FixtureStep::SleepMs { ms: 8_000 });
        script.answer(json!({"result": {"data": rows}}));
    }
    let a = script.full(&[row("b", "/b", 2_000, "yo")]).adapter(&home.0);
    assert_eq!(ids(&list(&a).await), ["a"]);
    // One request, not the index and then everything.
    assert_eq!(ids(&list(&a).await), ["b"]);
}

/// The Hub gives up on a listing after 15 s. With much history a full one takes longer.
#[tokio::test(start_paused = true)]
async fn a_full_listing_goes_on_when_the_caller_stops_waiting() {
    let home = Home::new("slow");
    let rows = [row("a", "/a", 2_000, "hi")];
    let mut script = Script::new();
    script.expect(json!({"method": "thread/list"}));
    script.0.push(FixtureStep::SleepMs { ms: 40_000 });
    script.answer(json!({"result": {"data": rows}}));
    let a = script.index(&rows).index(&rows).adapter(&home.0);
    let first = tokio::time::timeout(Duration::from_secs(15), list(&a)).await;
    assert!(first.is_err());
    minutes(1).await;
    assert_eq!(ids(&list(&a).await), ["a"]);
}

#[tokio::test(start_paused = true)]
async fn one_folder_is_always_listed_in_full() {
    let home = Home::new("folder");
    let mut script = Script::new()
        .full(&[row("a", "/a", 2_000, "hi")])
        .index(&[row("a", "/old", 2_000, "hi")]);
    script.expect(json!({"method": "thread/list", "params": {"cwd": "/a"}}));
    script.answer(json!({"result": {"data": [row("a", "/a", 2_000, "fresh")]}}));
    let a = script.adapter(&home.0);
    list(&a).await;
    let page = a
        .list_sessions(ListQuery {
            cwd: Some("/a".into()),
            limit: HUB,
            ..ListQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(page.items[0].title.as_deref(), Some("fresh"));
}
