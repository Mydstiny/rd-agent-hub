//! `session.read` snapshot consistency (A07) and byte-bounded history pages (C01).

use async_trait::async_trait;
use hub_adapters::{
    AdapterError, AdapterEvent, AdapterResult, EnvSnapshot, ExternalActivity, HarnessAdapter,
    HistoryPage, ListQuery, LiveSession, LoginEnv, NativeSessionMeta, OneShotReq, OpenSpec, Page,
    PageReq, ProbeResult, QuotaSnapshot, SpectateHandle,
};
use hub_core::paths::HubPaths;
use hub_core::pki::sha256_hex;
use hub_core::runtime::{
    ConnectionHandle, HubRuntime, OutboundMsg, OutboundQueue, RequestContext, RuntimeTuning,
};
use hub_core::storage::{DeviceRecord, now_ms};
use hub_proto::{
    Capabilities, ConnectionScope, DeviceKind, DeviceRole, EventKind, HarnessId, HarnessState,
    Item, ItemPayload, ItemStatus, MethodName, ModeInfo, NormMode, NoticeCode, Quota, QuotaState,
    SessionConfig, Turn, TurnStatus,
};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

type Hook = Box<dyn FnOnce() + Send>;

/// Harness whose history/config reads run a test hook while `session.read` is awaiting them.
struct HookAdapter {
    sessions: Mutex<Vec<NativeSessionMeta>>,
    history: Mutex<Vec<Item>>,
    on_read_history: Mutex<Option<Hook>>,
    on_read_config: Mutex<Option<Hook>>,
    /// How often the sessions were listed.
    lists: AtomicUsize,
}

impl HookAdapter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            sessions: Mutex::new(Vec::new()),
            history: Mutex::new(Vec::new()),
            on_read_history: Mutex::new(None),
            on_read_config: Mutex::new(None),
            lists: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl HarnessAdapter for HookAdapter {
    fn id(&self) -> HarnessId {
        HarnessId::Codex
    }

    async fn probe(&self, _env: &LoginEnv) -> ProbeResult {
        ProbeResult {
            id: HarnessId::Codex,
            installed: true,
            executable: Some(PathBuf::from("/usr/local/bin/mock-harness")),
            version: Some("1.0.0".to_string()),
            untested: false,
            state: HarnessState::Ready,
            error: None,
            caps: Capabilities {
                modes: vec![ModeInfo {
                    id: "ask".into(),
                    norm: NormMode::Ask,
                    rank: 1,
                    label_key: "mode.ask".into(),
                }],
                ..Capabilities::default()
            },
            models: Vec::new(),
        }
    }

    async fn list_sessions(&self, _q: ListQuery) -> AdapterResult<Page<NativeSessionMeta>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        Ok(Page {
            items: self.sessions.lock().unwrap().clone(),
            next: None,
        })
    }

    async fn read_history(&self, _native_id: &str, _page: PageReq) -> AdapterResult<HistoryPage> {
        let hook = self.on_read_history.lock().unwrap().take();
        if let Some(hook) = hook {
            tokio::time::sleep(Duration::from_millis(5)).await;
            hook();
        }
        Ok(HistoryPage {
            items: self.history.lock().unwrap().clone(),
            more: false,
        })
    }

    async fn read_config(&self, _native_id: &str) -> Option<SessionConfig> {
        let hook = self.on_read_config.lock().unwrap().take();
        if let Some(hook) = hook {
            tokio::time::sleep(Duration::from_millis(5)).await;
            hook();
        }
        None
    }

    async fn open(
        &self,
        _spec: OpenSpec,
        _events: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<Box<dyn LiveSession>> {
        Err(AdapterError::Unsupported("open".into()))
    }

    async fn external_activity(&self) -> AdapterResult<Vec<ExternalActivity>> {
        Ok(Vec::new())
    }

    async fn spectate(
        &self,
        _native_id: &str,
        _events: mpsc::UnboundedSender<AdapterEvent>,
    ) -> AdapterResult<SpectateHandle> {
        Err(AdapterError::Unsupported("spectate".into()))
    }

    async fn quota(&self) -> AdapterResult<QuotaSnapshot> {
        Ok(QuotaSnapshot {
            quota: Quota {
                harness: HarnessId::Codex,
                plan: None,
                updated_at: now_ms(),
                windows: Vec::new(),
                usage: None,
                state: QuotaState::Ok,
                limited: None,
                reason: None,
            },
        })
    }

    async fn environment(&self, _cwd: &Path) -> AdapterResult<EnvSnapshot> {
        Ok(EnvSnapshot::default())
    }

    async fn models(&self, _cwd: &Path) -> AdapterResult<Vec<hub_proto::ModelInfo>> {
        Ok(Vec::new())
    }

    async fn set_archived(&self, _native_id: &str, _archived: bool) -> AdapterResult<()> {
        Ok(())
    }

    async fn oneshot(&self, _req: OneShotReq) -> AdapterResult<String> {
        Ok(String::new())
    }
}

fn make_temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rd-hub-read-{label}-{}",
        ulid::Ulid::new().to_string().to_lowercase()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn fast_tuning() -> RuntimeTuning {
    RuntimeTuning {
        skip_login_env_capture: true,
        enable_maintenance_loop: false,
        ..RuntimeTuning::default()
    }
}

fn make_ctx(rt: &HubRuntime) -> RequestContext {
    let now = now_ms();
    let dev = DeviceRecord {
        id: "dev1".into(),
        name: "Phone".into(),
        kind: DeviceKind::Phone,
        fingerprint: sha256_hex(b"fp-dev1"),
        expires_at: now + 3600 * 1000,
        next_fingerprint: None,
        next_expires_at: None,
        role: DeviceRole::Operator,
        cap: None,
        created_at: now,
        last_seen_at: now,
        revoked: false,
    };
    rt.db.insert_device(&dev).unwrap();
    RequestContext {
        conn_id: "conn-dev1".into(),
        device: dev.clone(),
        peer_fingerprint: dev.fingerprint.clone(),
        matched_next_cert: false,
        scope: ConnectionScope::Full,
        locale: "en-US".to_string(),
    }
}

fn assistant(id: &str, turn: &str, seq: u64, ts: i64, text: String) -> Item {
    Item {
        id: id.into(),
        turn: turn.into(),
        seq,
        ts,
        status: ItemStatus::Done,
        agent: None,
        payload: ItemPayload::Assistant { text },
    }
}

fn notice(id: &str, seq: u64, ts: i64) -> Item {
    Item {
        id: id.into(),
        turn: String::new(),
        seq,
        ts,
        status: ItemStatus::Done,
        agent: None,
        payload: ItemPayload::Notice {
            level: hub_proto::NoticeLevel::Info,
            code: NoticeCode::ExternalFinished,
            data: None,
        },
    }
}

async fn start(
    label: &str,
) -> (
    PathBuf,
    Arc<HubRuntime>,
    Arc<HookAdapter>,
    RequestContext,
    String,
) {
    start_tuned(label, fast_tuning()).await
}

async fn start_tuned(
    label: &str,
    tuning: RuntimeTuning,
) -> (
    PathBuf,
    Arc<HubRuntime>,
    Arc<HookAdapter>,
    RequestContext,
    String,
) {
    let base = make_temp_dir(label);
    let proj = base.join("proj");
    fs::create_dir_all(&proj).unwrap();
    let base_ts = now_ms() - 3_600_000;
    let adapter = HookAdapter::new();
    adapter.sessions.lock().unwrap().push(NativeSessionMeta {
        native_id: "native-1".into(),
        cwd: proj.clone(),
        title: Some("External".into()),
        created_at: base_ts,
        updated_at: base_ts + 100_000,
        turn_count: 1,
        config: SessionConfig {
            model: None,
            effort: None,
            mode: "ask".into(),
            norm: NormMode::Ask,
            fast: None,
        },
        archived: false,
        app: None,
    });
    {
        let mut hist = adapter.history.lock().unwrap();
        for i in 1..=3u64 {
            hist.push(assistant(
                &format!("h{i}"),
                "turn_1",
                i,
                base_ts + i as i64 * 1000,
                format!("history {i}"),
            ));
        }
    }
    let rt = HubRuntime::start_with_adapters(
        HubPaths::from_root(base.join("hub")),
        tuning,
        vec![adapter.clone()],
    )
    .await
    .unwrap();
    rt.add_root(&proj).unwrap();
    let ctx = make_ctx(&rt);
    assert_eq!(rt.sync_local_sessions().await.unwrap(), 1);
    let sid = rt.list_sessions_summary().unwrap()[0].sid.clone();
    (base, rt, adapter, ctx, sid)
}

fn ids(read: &Value) -> Vec<String> {
    read["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| it["id"].as_str().unwrap().to_string())
        .collect()
}

/// Writes an item the way the live runtime does (row first, then its event) and records the seq.
fn complete_item(rt: &Arc<HubRuntime>, sid: &str, item: Item, seqs: &Arc<Mutex<Vec<u64>>>) {
    rt.db.upsert_item(sid, &item).unwrap();
    let ev = rt
        .publish_event(
            EventKind::ItemCompleted,
            Some(sid),
            json!({ "item": serde_json::to_value(&item).unwrap() }),
        )
        .unwrap();
    seqs.lock().unwrap().push(ev.seq);
}

#[tokio::test]
async fn read_seq_and_items_come_from_one_snapshot() {
    let (base, rt, adapter, ctx, sid) = start("snapshot").await;
    let now = now_ms();
    let seqs: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));

    // 1. A completion lands while the Hub is still syncing history from the harness (before the
    //    snapshot): the page must include it and `seq` must cover its event.
    {
        let rt2 = Arc::clone(&rt);
        let sid2 = sid.clone();
        let seqs2 = Arc::clone(&seqs);
        *adapter.on_read_history.lock().unwrap() = Some(Box::new(move || {
            complete_item(&rt2, &sid2, notice("early", 50, now), &seqs2);
        }));
    }
    // 2. Another completion lands between reading the items and returning `seq` (while the Hub
    //    reads the harness config): it must not be hidden behind the returned `seq`.
    {
        let rt2 = Arc::clone(&rt);
        let sid2 = sid.clone();
        let seqs2 = Arc::clone(&seqs);
        *adapter.on_read_config.lock().unwrap() = Some(Box::new(move || {
            complete_item(&rt2, &sid2, notice("late", 60, now + 1), &seqs2);
        }));
    }

    let read = rt
        .dispatch_rpc(&ctx, MethodName::SessionRead, json!({ "sid": sid }), None)
        .await
        .unwrap();
    let seq = read["seq"].as_u64().unwrap();
    let recorded = seqs.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2, "both hooks ran");
    let page = ids(&read);

    // Invariant: every completion is either in the page (and its event <= seq) or strictly newer
    // than seq, so a client that drops events <= seq loses nothing.
    assert!(page.contains(&"early".to_string()), "page: {page:?}");
    assert!(recorded[0] <= seq);
    assert!(!page.contains(&"late".to_string()), "page: {page:?}");
    assert!(
        recorded[1] > seq,
        "late event {} hidden behind seq {seq}",
        recorded[1]
    );

    // Replaying everything after `seq` brings the late item; nothing replays twice.
    let replay: Vec<u64> = recorded.iter().copied().filter(|s| *s > seq).collect();
    assert_eq!(replay, vec![recorded[1]]);

    // The next read sees the late item and a seq that covers it.
    let again = rt
        .dispatch_rpc(&ctx, MethodName::SessionRead, json!({ "sid": sid }), None)
        .await
        .unwrap();
    assert!(ids(&again).contains(&"late".to_string()));
    assert!(again["seq"].as_u64().unwrap() >= recorded[1]);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

/// Steps of subagents are not part of the conversation's pages: a page of them alone looked empty.
#[tokio::test]
async fn pages_leave_out_what_subagents_did() {
    let (base, rt, _adapter, _ctx, sid) = start("subagents").await;
    for seq in 1..=200u64 {
        let mut item = assistant(&format!("i{seq}"), "turn_1", seq, seq as i64, "x".into());
        if seq > 20 {
            item.agent = Some("agent-a".to_string());
        }
        rt.db.upsert_item(&sid, &item).unwrap();
    }
    let page = rt
        .db
        .read_session_snapshot(&sid, None, 15, 1 << 20, false)
        .unwrap()
        .unwrap();
    let ids: Vec<&str> = page.items.iter().map(|i| i.id.as_str()).collect();
    assert_eq!((ids.len(), ids[0], ids[14]), (15, "i6", "i20"));
    assert!(page.more);

    rt.close_all_sessions().await;
    let _ = std::fs::remove_dir_all(&base);
}

fn seed_large_history(rt: &HubRuntime, sid: &str, count: u64, item_bytes: usize) {
    let now = now_ms();
    for i in 1..=count {
        let turn = format!("t{i}");
        rt.db
            .upsert_turn(
                sid,
                &Turn {
                    id: turn.clone(),
                    index: i as u32,
                    started_at: now + i as i64,
                    ended_at: Some(now + i as i64),
                    status: TurnStatus::Completed,
                    checkpoint: None,
                },
            )
            .unwrap();
        rt.db
            .upsert_item(
                sid,
                &assistant(
                    &format!("big{i}"),
                    &turn,
                    1000 + i,
                    now + i as i64,
                    "x".repeat(item_bytes),
                ),
            )
            .unwrap();
    }
}

#[tokio::test]
async fn history_pages_are_bounded_by_bytes_and_carry_only_their_turns() {
    let (base, rt, adapter, ctx, sid) = start("bytes").await;
    // Only the seeded rows: work the harness recorded outside the Hub's turns would be merged in.
    adapter.history.lock().unwrap().clear();
    // 30 items of ~100 KiB: 3 MiB in all, over the default page budget.
    seed_large_history(&rt, &sid, 30, 100 * 1024);

    // Old client: no maxBytes. The default budget keeps the page far under the 4 MiB WS limit.
    let first = rt
        .dispatch_rpc(&ctx, MethodName::SessionRead, json!({ "sid": sid }), None)
        .await
        .unwrap();
    let first_bytes = serde_json::to_vec(&first).unwrap().len();
    assert!(
        first_bytes < 3 * 1024 * 1024,
        "page was {first_bytes} bytes"
    );
    assert_eq!(first["more"], true);
    assert!(ids(&first).len() < 30);

    // New client with an explicit budget: pages of two items, walked back to the start.
    let mut seen: Vec<String> = Vec::new();
    let mut before: Option<u64> = None;
    let mut pages = 0;
    loop {
        let mut params = json!({ "sid": sid, "maxBytes": 250 * 1024 });
        if let Some(b) = before {
            params["before"] = json!(b);
        }
        let page = rt
            .dispatch_rpc(&ctx, MethodName::SessionRead, params, None)
            .await
            .unwrap();
        pages += 1;
        let page_ids = ids(&page);
        assert!(!page_ids.is_empty() && page_ids.len() <= 2, "{page_ids:?}");
        assert!(serde_json::to_vec(&page["items"]).unwrap().len() <= 250 * 1024);
        // Turns: only the ones this page refers to (and, on the latest page, newer turns).
        let turn_ids: Vec<String> = page["turns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().unwrap().to_string())
            .collect();
        let item_turns: Vec<String> = page["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|it| it["turn"].as_str().unwrap().to_string())
            .collect();
        for t in &item_turns {
            assert!(turn_ids.contains(t), "turn {t} missing from {turn_ids:?}");
        }
        if before.is_some() {
            assert_eq!(turn_ids.len(), item_turns.len());
        }
        let mut merged = page_ids.clone();
        merged.extend(seen);
        seen = merged;
        if page["more"] != true {
            break;
        }
        before = Some(page["items"][0]["seq"].as_u64().unwrap());
        assert!(pages < 40);
    }
    let big: Vec<String> = seen
        .iter()
        .filter(|id| id.starts_with("big"))
        .cloned()
        .collect();
    let expected: Vec<String> = (1..=30).map(|i| format!("big{i}")).collect();
    assert_eq!(big, expected, "every item exactly once, in order");

    // One item larger than the budget is still delivered on its own, so paging never stalls.
    let single = rt
        .dispatch_rpc(
            &ctx,
            MethodName::SessionRead,
            json!({ "sid": sid, "maxBytes": 1 }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(ids(&single), ["big30"]);
    assert_eq!(single["more"], true);

    rt.close_all_sessions().await;
    let _ = fs::remove_dir_all(&base);
}

/// Without a client the harnesses' own sessions are listed rarely; one that connects gets a fresh list at once.
#[tokio::test(start_paused = true)]
async fn local_sessions_are_listed_rarely_until_a_client_connects() {
    let tuning = RuntimeTuning {
        enable_maintenance_loop: true,
        enable_local_usage_scan: false,
        ..fast_tuning()
    };
    let (base, rt, adapter, ctx, _sid) = start_tuned("cadence", tuning).await;
    // Those installed on this computer answer in real time, which the paused clock skips.
    for other in hub_core::probe::REAL_HARNESSES {
        if other != HarnessId::Codex {
            rt.set_harness_enabled(other, false).unwrap();
        }
    }
    let lists = || adapter.lists.load(Ordering::SeqCst);
    // The folder just added asks for one more listing in the first minute.
    tokio::time::sleep(Duration::from_secs(90)).await;
    let settled = lists();
    tokio::time::sleep(Duration::from_secs(8 * 60)).await;
    assert_eq!(lists(), settled, "listed though nobody is connected");
    let more_than = async |n: usize, secs: u64| {
        for _ in 0..secs {
            if lists() > n {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        lists()
    };
    assert_eq!(more_than(settled, 4 * 60).await, settled + 1);

    // Meanwhile the title changed on this computer.
    adapter.sessions.lock().unwrap()[0].title = Some("Renamed".into());
    // Between two of the loop's minutes.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let before = lists();
    let outbound = Arc::new(OutboundQueue::new(1024));
    rt.register_connection(Arc::new(ConnectionHandle {
        conn_id: ctx.conn_id.clone(),
        device_id: ctx.device.id.clone(),
        peer_fingerprint: ctx.device.fingerprint.clone(),
        scope: ConnectionScope::Full,
        outbound: Arc::clone(&outbound),
        cancel_tx: tokio::sync::watch::channel(false).0,
        watched: Default::default(),
    }));
    assert_eq!(
        more_than(before, 25).await,
        before + 1,
        "a client that connects gets a fresh list"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut told = false;
    while let Ok(Some(OutboundMsg::Frame { text, .. })) =
        tokio::time::timeout(Duration::from_millis(100), outbound.pop()).await
    {
        told |= text.contains("session.upserted") && text.contains("Renamed");
    }
    assert!(told, "the client hears of the new title");
    rt.shutdown().await;
    let _ = fs::remove_dir_all(&base);
}
