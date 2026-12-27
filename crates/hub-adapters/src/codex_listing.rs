//! What `codex app-server` lists, without reading every rollout each time.
//!
//! A plain `thread/list` reads all rollout files again: many seconds of CPU with some GB of history.
//! With `useStateDbOnly` it answers from Codex's index at once, but the index alone is not good enough:
//! it keeps the folder a thread had long ago and names threads that the full answer leaves out. So one
//! full answer is kept per app-server, and the index only says what changed since.

use crate::common::{JsonRpcClient, RpcFailure, now_ms};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// The largest page Codex is asked for.
pub(crate) const PAGE: usize = 200;
const MAX_PAGES: usize = 15;
/// A full listing is never older than this when somebody asks.
const FULL_EVERY: Duration = Duration::from_secs(30 * 60);
/// Changes in the index (a new thread, one that is gone) bring the next full listing forward, at most this often.
const NEWS_EVERY: Duration = Duration::from_secs(5 * 60);
/// How long a caller that can already be answered waits for a full listing; it goes on by itself.
const SCAN_WAIT: Duration = Duration::from_secs(3);
const SCAN_TIMEOUT: Duration = Duration::from_secs(120);
const INDEX_TIMEOUT: Duration = Duration::from_secs(10);

/// The listing of one app-server; a new app-server starts with an empty one.
#[derive(Default)]
pub(crate) struct CodexListing {
    state: Mutex<State>,
    /// Held during a full listing: there is one at a time.
    scanning: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct State {
    /// This Codex refuses or ignores `useStateDbOnly`.
    index_unusable: bool,
    full: Option<Arc<FullListing>>,
    news_at: Option<Instant>,
}

struct FullListing {
    taken_at: Instant,
    /// When the request was sent, unix ms.
    asked_ms: i64,
    rows: Vec<Value>,
    /// The index right after it. The two disagree for good on some threads, so only what differs from this is news.
    index: HashMap<String, Value>,
    left_out: HashMap<String, LeftOut>,
}

/// A thread the index names and the full listing does not.
struct LeftOut {
    /// `None`: it changed while the full listing ran, which may just have missed it.
    updated: Option<i64>,
    /// How many full listings left it out after it had changed.
    misses: u32,
}

fn id_of(row: &Value) -> Option<&str> {
    row.get("id").and_then(Value::as_str)
}

/// Codex counts in seconds.
fn updated_ms(row: &Value) -> i64 {
    let t = row.get("updatedAt").and_then(Value::as_i64).unwrap_or(0);
    if t < 10_000_000_000 { t * 1000 } else { t }
}

impl FullListing {
    fn new(
        rows: Vec<Value>,
        index: Vec<Value>,
        asked_ms: i64,
        previous: Option<&FullListing>,
    ) -> Self {
        let listed: HashSet<&str> = rows.iter().filter_map(id_of).collect();
        let mut left_out = HashMap::new();
        for row in &index {
            let Some(id) = id_of(row).filter(|id| !listed.contains(id)) else {
                continue;
            };
            let updated = Some(updated_ms(row)).filter(|t| t + 999 < asked_ms);
            let misses = match previous.and_then(|p| p.left_out.get(id)) {
                Some(before) if before.updated == updated && updated.is_some() => before.misses,
                Some(before) => before.misses + 1,
                None => 1,
            };
            left_out.insert(id.to_string(), LeftOut { updated, misses });
        }
        let index = index
            .into_iter()
            .filter_map(|row| Some((id_of(&row)?.to_string(), row)))
            .collect();
        Self {
            taken_at: Instant::now(),
            asked_ms,
            rows,
            index,
            left_out,
        }
    }

    /// The full listing brought up to date from the index, and whether the index shows something only
    /// another full listing can settle.
    ///
    /// Threads seen for the first time are held back until then. The Hub files a session under the folder
    /// it first hears of and keeps it, and nothing in an index row tells a good one from one the full
    /// listing leaves out: those too can have their rollout file, an existing folder and a preview.
    fn with_index(&self, index: &[Value]) -> (Vec<Value>, bool) {
        let now: HashMap<&str, &Value> =
            index.iter().filter_map(|r| Some((id_of(r)?, r))).collect();
        let mut news = false;
        let mut rows = Vec::with_capacity(self.rows.len());
        let mut listed = HashSet::new();
        for row in &self.rows {
            let Some(id) = id_of(row) else { continue };
            listed.insert(id);
            let before = self.index.get(id);
            match now.get(id) {
                Some(fresh) => rows.push(self.updated_row(row, before, fresh)),
                // Archived or deleted.
                None if before.is_some() => news = true,
                None => rows.push(row.clone()),
            }
        }
        news |= now
            .iter()
            .filter(|(id, _)| !listed.contains(*id))
            .any(|(id, row)| {
                self.left_out
                    .get(*id)
                    .is_none_or(|l| l.misses < 2 && l.updated != Some(updated_ms(row)))
            });
        (rows, news)
    }

    fn updated_row(&self, row: &Value, before: Option<&Value>, fresh: &Value) -> Value {
        let mut row = row.clone();
        let t = updated_ms(fresh);
        if t > updated_ms(&row)
            && (before.is_none_or(|b| updated_ms(b) != t) || t + 999 >= self.asked_ms)
        {
            row["updatedAt"] = fresh["updatedAt"].clone();
        }
        for key in ["name", "preview"] {
            if let Some(text) = fresh.get(key).and_then(Value::as_str)
                && !text.trim().is_empty()
                && before.and_then(|b| b.get(key)).and_then(Value::as_str) != Some(text)
            {
                row[key] = Value::String(text.to_string());
            }
        }
        row
    }
}

/// All pages of `thread/list` for the threads the user started, not archived.
async fn walk(
    rpc: &JsonRpcClient,
    index_only: bool,
    timeout: Duration,
) -> Result<Vec<Value>, RpcFailure> {
    let mut rows = Vec::new();
    let mut seen = HashSet::new();
    let mut cursor: Option<String> = None;
    for _ in 0..MAX_PAGES {
        let mut params = json!({
            "archived": false,
            "limit": PAGE,
            "sourceKinds": ["cli", "vscode", "appServer"],
        });
        if index_only {
            params["useStateDbOnly"] = Value::Bool(true);
        }
        if let Some(ref cur) = cursor {
            params["cursor"] = Value::String(cur.clone());
        }
        let mut res = rpc.call("thread/list", params, Some(timeout)).await?;
        let key = if res.get("data").is_some() {
            "data"
        } else {
            "threads"
        };
        if let Some(Value::Array(page)) = res.get_mut(key).map(Value::take) {
            for row in page {
                if id_of(&row).is_some_and(|id| seen.insert(id.to_string())) {
                    rows.push(row);
                }
            }
        }
        let next = res
            .get("nextCursor")
            .and_then(Value::as_str)
            .filter(|c| !c.is_empty())
            .map(ToString::to_string);
        if next.is_none() || next == cursor {
            break;
        }
        cursor = next;
    }
    Ok(rows)
}

impl CodexListing {
    /// Every thread the user started and did not archive. `None`: ask Codex page by page, as this one has no usable
    /// index or did not answer.
    pub(crate) async fn rows(self: &Arc<Self>, rpc: &Arc<JsonRpcClient>) -> Option<Vec<Value>> {
        let full = {
            let st = self.state.lock().unwrap();
            if st.index_unusable {
                return None;
            }
            st.full.clone()
        };
        let Some(full) = full else {
            return self.scan(rpc).await;
        };
        let index = match walk(rpc, true, INDEX_TIMEOUT).await {
            Ok(index) => index,
            Err(err) => {
                if matches!(err, RpcFailure::Refused { .. }) {
                    self.state.lock().unwrap().index_unusable = true;
                }
                return None;
            }
        };
        let (rows, news) = full.with_index(&index);
        if (full.taken_at.elapsed() >= FULL_EVERY || (news && self.may_scan_for_news()))
            && let Ok(Some(fresh)) = tokio::time::timeout(SCAN_WAIT, self.scan(rpc)).await
        {
            return Some(fresh);
        }
        Some(rows)
    }

    fn may_scan_for_news(&self) -> bool {
        let mut st = self.state.lock().unwrap();
        let may = st.news_at.is_none_or(|t| t.elapsed() >= NEWS_EVERY);
        if may {
            st.news_at = Some(Instant::now());
        }
        may
    }

    /// A full listing in its own task: a caller that stops waiting does not throw away the work, which would only
    /// be done again for the next one.
    async fn scan(self: &Arc<Self>, rpc: &Arc<JsonRpcClient>) -> Option<Vec<Value>> {
        let (me, rpc, asked) = (Arc::clone(self), Arc::clone(rpc), Instant::now());
        tokio::spawn(async move { me.scan_now(&rpc, asked).await })
            .await
            .ok()
            .flatten()
    }

    async fn scan_now(&self, rpc: &JsonRpcClient, asked: Instant) -> Option<Vec<Value>> {
        let _one = self.scanning.lock().await;
        let previous = {
            let st = self.state.lock().unwrap();
            if st.index_unusable {
                return None;
            }
            st.full.clone()
        };
        // Another caller's, finished while this one waited for its turn.
        if let Some(done) = previous.as_ref().filter(|f| f.taken_at >= asked) {
            return Some(done.rows.clone());
        }
        let asked_ms = now_ms();
        let started = Instant::now();
        let rows = walk(rpc, false, SCAN_TIMEOUT).await.ok()?;
        let full_took = started.elapsed();
        let started = Instant::now();
        let index = walk(rpc, true, SCAN_TIMEOUT).await;
        let index_took = started.elapsed();
        // As slow as the full listing: this Codex does not know the parameter and read everything again.
        let ignored = index_took > Duration::from_secs(2) && index_took * 2 > full_took;
        let mut st = self.state.lock().unwrap();
        match index {
            Ok(index) if !ignored => {
                let full = FullListing::new(rows.clone(), index, asked_ms, previous.as_deref());
                st.full = Some(Arc::new(full));
            }
            _ => st.index_unusable = true,
        }
        Some(rows)
    }
}
