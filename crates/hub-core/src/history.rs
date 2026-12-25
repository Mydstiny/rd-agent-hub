//! Keeps the cached items of a session the Hub does not run in step with the harness's own history.
//!
//! Two cases: a session the Hub never drove is a copy of the source ([`plan_history_sync`]); a session the
//! Hub drove once also holds items the Hub made itself, under ids the source does not know, so only the work
//! done outside the Hub's own turns is taken from the source ([`plan_history_merge`]).

use crate::error::{HubError, HubResult};
use crate::runtime::HubRuntime;
use crate::storage::{SessionRow, settle_open_item};
use hub_adapters::PageReq;
use hub_proto::{Item, ItemPayload, ItemStatus, SessionControl, Turn, TurnStatus};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

/// 解析规则版本：改动任一 harness 的历史解析结果时加一，已缓存的外部会话会在下次打开时按新规则重写。
pub(crate) const ITEM_PARSER_REV: &str = "9";

/// The same message is stamped by the Hub and by the harness at slightly different moments.
const TWIN_WINDOW_MS: i64 = 15 * 60 * 1000;
/// A prompt can be written down by the harness just before the Hub hears that its turn started, and the last
/// lines of a turn just after it ended.
const TURN_EDGE_MS: i64 = 2_000;
/// How long after its last item a turn that failed can still have written something. Its `ended_at` is not
/// trusted: after a crash that is the moment the Hub was started again.
const FAILED_TURN_TAIL_MS: i64 = 60_000;

/// 同步会给缓存条目重新编号；客户端手里的「加载更早」游标还是旧编号，用这张表换算。
#[derive(Debug, Default)]
pub(crate) struct SeqRemap {
    /// (旧 seq, 新 seq)，按旧 seq 升序，只含同步后仍在的行。
    pairs: Vec<(u64, u64)>,
    /// 同步后最大的新 seq。
    max_new: u64,
}

impl SeqRemap {
    /// `before` 指向客户端已有的最早一条；换成同一条（若已删除则取它之后第一条仍在的）的新编号。
    pub(crate) fn map_before(&self, before: u64) -> u64 {
        let idx = self.pairs.partition_point(|(old, _)| *old < before);
        match self.pairs.get(idx) {
            Some((_, new)) => *new,
            None => self.max_new + 1,
        }
    }
}

/// 一次历史同步要写入/删除的行，以及旧 `seq` 到新 `seq` 的映射。
#[derive(Default)]
struct HistoryPlan {
    write: Vec<Item>,
    delete: Vec<String>,
    remap: SeqRemap,
    hub_made: HashSet<String>,
}

pub(crate) struct HistorySync {
    pub remap: SeqRemap,
    /// Source ids of what the Hub's own turns produced; the cache has those items under the Hub's ids.
    pub hub_made: HashSet<String>,
}

fn same_item(a: &Item, b: &Item) -> bool {
    serde_json::to_value(a).ok() == serde_json::to_value(b).ok()
}

/// 把源记录（按源顺序）与缓存条目合并：源记录条目全部保留并按源顺序排列，缓存里的提示条目
/// 按时间插到最后一条不晚于它的历史条目之后，其余不在源记录里的缓存条目删除。返回需要写入的行
/// （内容或位置有变化的）和要删除的行。
fn plan_history_sync(history: Vec<Item>, existing: &[Item]) -> HistoryPlan {
    let mut seen = HashSet::new();
    let history: Vec<Item> = history
        .into_iter()
        .filter(|it| seen.insert(it.id.clone()))
        .collect();
    let mut notices: Vec<&Item> = Vec::new();
    let mut delete = Vec::new();
    for it in existing {
        if seen.contains(&it.id) {
            continue;
        }
        if matches!(it.payload, ItemPayload::Notice { .. }) {
            notices.push(it);
        } else {
            delete.push(it.id.clone());
        }
    }
    // 提示条目插在第 slot 条历史条目之前；同一位置的多条提示保持原先的先后。
    let mut slotted: Vec<(usize, u64, &Item)> = notices
        .into_iter()
        .map(|n| {
            let slot = history
                .iter()
                .rposition(|h| h.ts <= n.ts)
                .map_or(0, |i| i + 1);
            (slot, n.seq, n)
        })
        .collect();
    slotted.sort_by_key(|(slot, seq, _)| (*slot, *seq));

    let mut merged: Vec<Item> = Vec::with_capacity(history.len() + slotted.len());
    let mut notice_iter = slotted.into_iter().peekable();
    for (i, h) in history.into_iter().enumerate() {
        while let Some((_, _, n)) = notice_iter.next_if(|(slot, _, _)| *slot <= i) {
            merged.push((*n).clone());
        }
        merged.push(h);
    }
    merged.extend(notice_iter.map(|(_, _, n)| n.clone()));

    let old_by_id: HashMap<&str, &Item> = existing.iter().map(|it| (it.id.as_str(), it)).collect();
    let mut write = Vec::new();
    let mut pairs = Vec::new();
    let mut max_new = 0;
    for (new_seq, mut item) in (1u64..).zip(merged) {
        item.seq = new_seq;
        max_new = new_seq;
        match old_by_id.get(item.id.as_str()) {
            Some(old) => {
                pairs.push((old.seq, new_seq));
                if !same_item(old, &item) {
                    write.push(item);
                }
            }
            None => write.push(item),
        }
    }
    pairs.sort_unstable();
    HistoryPlan {
        write,
        delete,
        remap: SeqRemap { pairs, max_new },
        hub_made: HashSet::new(),
    }
}

/// What identifies an item across the Hub's and the harness's ids. `None` for kinds that carry nothing to
/// compare; those are told apart by time only.
fn twin_key(item: &Item) -> Option<(u8, String)> {
    let words = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    match &item.payload {
        ItemPayload::User { text, .. } => {
            // The Hub sends attached project files as trailing `@path` lines and shows them as chips.
            let mut lines: Vec<&str> = text.trim().lines().collect();
            while lines.last().is_some_and(|l| {
                let l = l.trim();
                l.is_empty() || (l.starts_with('@') && l.len() > 1)
            }) {
                lines.pop();
            }
            let kept = words(&lines.join("\n"));
            Some((0, if kept.is_empty() { words(text) } else { kept }))
        }
        ItemPayload::Assistant { text } => Some((1, words(text))),
        ItemPayload::Reasoning { text } => Some((2, words(text))),
        ItemPayload::Subagent { agent_id, .. } => Some((3, agent_id.clone())),
        _ => None,
    }
    .filter(|(_, key)| !key.is_empty())
}

/// The time each Hub turn covers.
fn hub_turn_spans(turns: &[Turn], cached: &[Item]) -> Vec<(i64, i64)> {
    let mut last_item: HashMap<&str, i64> = HashMap::new();
    for it in cached {
        if !matches!(it.payload, ItemPayload::Notice { .. }) {
            let last = last_item.entry(it.turn.as_str()).or_insert(it.ts);
            *last = (*last).max(it.ts);
        }
    }
    turns
        .iter()
        .map(|t| {
            let last = last_item
                .get(t.id.as_str())
                .copied()
                .unwrap_or(t.started_at)
                .max(t.started_at);
            let end = match (t.ended_at, t.status) {
                (Some(end), TurnStatus::Failed) => end.min(last + FAILED_TURN_TAIL_MS),
                (Some(end), _) => end.max(last),
                (None, _) => last,
            };
            (t.started_at, end)
        })
        .collect()
}

/// Adds to the cache what the source recorded outside the Hub's turns, and refreshes what was taken from the
/// source before. Items the Hub made stay as they are. `floor`: nothing up to this time is added (the
/// conversation was rewound then, and the source may still list what was taken back). `idle`: nothing drives
/// the session, so an item still open in the cache can be closed.
fn plan_history_merge(
    history: Vec<Item>,
    cached: &[Item],
    turns: &[Turn],
    floor: i64,
    idle: bool,
) -> HistoryPlan {
    let spans = hub_turn_spans(turns, cached);
    let hub_turns: HashSet<&str> = turns.iter().map(|t| t.id.as_str()).collect();
    let in_hub_turn = |it: &Item| {
        let user = matches!(it.payload, ItemPayload::User { .. });
        let (before, after) = if user {
            (TURN_EDGE_MS, 0)
        } else {
            (0, TURN_EDGE_MS)
        };
        spans
            .iter()
            .any(|(start, end)| it.ts >= start - before && it.ts <= end + after)
    };

    let mut seen = HashSet::new();
    let history: Vec<Item> = history
        .into_iter()
        .filter(|it| seen.insert(it.id.clone()))
        .collect();
    let by_id: HashMap<&str, usize> = cached
        .iter()
        .enumerate()
        .map(|(i, it)| (it.id.as_str(), i))
        .collect();
    let mut twins: HashMap<(u8, String), VecDeque<usize>> = HashMap::new();
    for (i, it) in cached.iter().enumerate() {
        if !seen.contains(&it.id)
            && let Some(key) = twin_key(it)
        {
            twins.entry(key).or_default().push_back(i);
        }
    }

    let mut take_twin = |h: &Item| {
        let waiting = twins.get_mut(&twin_key(h)?)?;
        let pos = waiting.iter().position(|&i| {
            h.ts <= 0 || cached[i].ts <= 0 || (cached[i].ts - h.ts).abs() <= TWIN_WINDOW_MS
        })?;
        waiting.remove(pos)
    };
    // Where each source item already is in the cache.
    let mut doubled: HashSet<usize> = HashSet::new();
    let found: Vec<Option<usize>> = history
        .iter()
        .map(|h| match by_id.get(h.id.as_str()) {
            // Cached from the source and once more by the Hub that made it (spectating used to do that).
            Some(&copy) if in_hub_turn(h) => match take_twin(h) {
                Some(own) => {
                    doubled.insert(copy);
                    Some(own)
                }
                None => Some(copy),
            },
            Some(&i) => Some(i),
            None => take_twin(h),
        })
        .collect();
    let last_found = found.iter().rposition(Option::is_some);

    // First cached position that a later source item occupies: nothing may be placed behind it.
    let mut limit_after = vec![cached.len(); history.len()];
    let mut limit = cached.len();
    for i in (0..history.len()).rev() {
        limit_after[i] = limit;
        if let Some(at) = found[i] {
            limit = limit.min(at);
        }
    }
    let mut newest = i64::MIN;
    let newest_ts: Vec<i64> = cached
        .iter()
        .map(|it| {
            newest = newest.max(it.ts);
            newest
        })
        .collect();

    let mut kept: Vec<Item> = cached.to_vec();
    let mut added: Vec<(usize, Item)> = Vec::new();
    let mut hub_made = HashSet::new();
    let mut slot = 0usize;
    for (i, h) in history.into_iter().enumerate() {
        if let Some(at) = found[i] {
            slot = slot.max(at + 1);
            let own = &mut kept[at];
            if own.id != h.id {
                hub_made.insert(h.id);
            } else if in_hub_turn(&h) {
                if own.status == ItemStatus::Running && h.status != ItemStatus::Running {
                    own.status = h.status;
                    own.payload = h.payload;
                }
                hub_made.insert(h.id);
            } else {
                let kept_turn = hub_turns
                    .contains(own.turn.as_str())
                    .then(|| own.turn.clone());
                let seq = own.seq;
                *own = h;
                own.seq = seq;
                if let Some(turn) = kept_turn {
                    own.turn = turn;
                }
            }
            continue;
        }
        let new = if h.ts > 0 {
            h.ts > floor && !in_hub_turn(&h)
        } else {
            // No time recorded: only what follows something already known can be placed.
            floor == 0 && last_found.is_some_and(|last| i > last)
        };
        if !new {
            hub_made.insert(h.id);
            continue;
        }
        let by_time = if h.ts > 0 {
            newest_ts.partition_point(|t| *t <= h.ts)
        } else {
            cached.len()
        };
        slot = by_time.min(limit_after[i]).max(slot);
        added.push((slot, h));
    }

    if idle {
        for own in &mut kept {
            settle_open_item(own, ItemStatus::Cancelled, None);
        }
    }

    // Cached rows keep their number unless something was put in front of them.
    let mut plan = HistoryPlan {
        hub_made,
        ..HistoryPlan::default()
    };
    let mut last = 0u64;
    let mut added = added.into_iter().peekable();
    let put_new = |last: &mut u64, mut item: Item, write: &mut Vec<Item>| {
        *last += 1;
        item.seq = *last;
        write.push(item);
    };
    for (i, mut own) in kept.into_iter().enumerate() {
        if doubled.contains(&i) {
            plan.delete.push(own.id);
            continue;
        }
        while let Some((_, item)) = added.next_if(|(slot, _)| *slot <= i) {
            put_new(&mut last, item, &mut plan.write);
        }
        let old_seq = own.seq;
        own.seq = old_seq.max(last + 1);
        last = own.seq;
        plan.remap.pairs.push((old_seq, own.seq));
        if !same_item(&own, &cached[i]) {
            plan.write.push(own);
        }
    }
    for (_, item) in added {
        put_new(&mut last, item, &mut plan.write);
    }
    plan.remap.pairs.sort_unstable();
    plan.remap.max_new = last;
    plan
}

fn floor_key(sid: &str) -> String {
    format!("history_floor:{sid}")
}

impl HubRuntime {
    /// Brings the item cache of a session the Hub does not run up to date with the harness's history.
    /// `None` when there was nothing to do (already read at this state, nothing readable, or the Hub took the
    /// session over meanwhile). With `force` the source is read even when the session did not change.
    ///
    /// 只改写内容或位置变了的行；以会话更新时间 + 解析规则版本为戳，源记录没变时不重读。
    pub(crate) async fn sync_history(
        &self,
        sid: &str,
        row: &SessionRow,
        force: bool,
    ) -> Option<HistorySync> {
        // One reader per session at a time; the next one usually finds the work done.
        let _guard = self
            .sessions
            .sid_lock(&format!("history:{sid}"))
            .lock_owned()
            .await;
        let turns = self.db.list_turns(sid).ok()?;
        let key = format!("history_synced:{sid}");
        let rev = if turns.is_empty() { "1" } else { "merge1" };
        let stamp = format!("{rev}:{ITEM_PARSER_REV}:{}", row.summary.updated_at);
        if !force && self.db.get_meta(&key).ok().flatten().as_deref() == Some(stamp.as_str()) {
            return None;
        }
        let page = self
            .get_adapter(row.harness)
            .ok()?
            .read_history(
                &row.native_id,
                PageReq {
                    before: None,
                    limit: usize::MAX,
                },
            )
            .await
            .ok()?;
        // 源记录暂时读不到内容时保留缓存原样，下次打开再试。
        if page.items.is_empty() || self.sessions.contains(sid).await {
            return None;
        }
        let db = self.db.clone();
        let owned = sid.to_string();
        let idle = row.summary.control != SessionControl::External;
        // The caller may stop waiting; the write must not land in a session that is running by then.
        let wanted = Arc::new(());
        let still_wanted = Arc::downgrade(&wanted);
        let plan = tokio::task::spawn_blocking(move || {
            let sid = owned.as_str();
            let cached = db.list_all_items(sid)?;
            let plan = if turns.is_empty() {
                plan_history_sync(page.items, &cached)
            } else {
                let floor = db
                    .get_meta(&floor_key(sid))?
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                plan_history_merge(page.items, &cached, &turns, floor, idle)
            };
            if still_wanted.strong_count() == 0 {
                return Err(HubError::Internal("no longer waited for".into()));
            }
            if !plan.write.is_empty() || !plan.delete.is_empty() {
                db.rewrite_session_items(sid, &plan.write, &plan.delete)?;
                tracing::info!(
                    sid,
                    written = plan.write.len(),
                    deleted = plan.delete.len(),
                    "synced session history from source"
                );
            }
            db.set_meta(&key, &stamp)?;
            db.set_meta(&format!("item_parser_rev:{sid}"), ITEM_PARSER_REV)?;
            HubResult::Ok(plan)
        })
        .await
        .ok()?;
        drop(wanted);
        match plan {
            Ok(plan) => Some(HistorySync {
                remap: plan.remap,
                hub_made: plan.hub_made,
            }),
            Err(err) => {
                tracing::warn!(sid, %err, "history sync failed");
                None
            }
        }
    }

    /// The conversation was rewound: what the source recorded until now must not come back.
    pub(crate) fn set_history_floor(&self, sid: &str, ts: i64) {
        let _ = self.db.set_meta(&floor_key(sid), &ts.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hub_proto::{ToolCategory, UserVia};

    fn item(id: &str, turn: &str, seq: u64, ts: i64, payload: ItemPayload) -> Item {
        Item {
            id: id.into(),
            turn: turn.into(),
            seq,
            ts,
            status: ItemStatus::Done,
            agent: None,
            payload,
        }
    }
    fn user(id: &str, turn: &str, seq: u64, ts: i64, text: &str) -> Item {
        item(
            id,
            turn,
            seq,
            ts,
            ItemPayload::User {
                text: text.into(),
                attachments: Vec::new(),
                refs: Vec::new(),
                via: UserVia::Desktop,
                device: None,
            },
        )
    }
    fn says(id: &str, turn: &str, seq: u64, ts: i64, text: &str) -> Item {
        item(
            id,
            turn,
            seq,
            ts,
            ItemPayload::Assistant { text: text.into() },
        )
    }
    fn tool(id: &str, turn: &str, seq: u64, ts: i64) -> Item {
        item(
            id,
            turn,
            seq,
            ts,
            ItemPayload::Tool {
                category: ToolCategory::Command,
                name: "Bash".into(),
                verb_key: "run".into(),
                target: id.into(),
                output: None,
                stats: None,
                images: None,
            },
        )
    }
    fn turn(id: &str, index: u32, start: i64, end: i64) -> Turn {
        Turn {
            id: id.into(),
            index,
            started_at: start,
            ended_at: Some(end),
            status: TurnStatus::Completed,
            checkpoint: None,
        }
    }
    /// The cache after applying a plan, in order.
    fn apply(cached: &[Item], plan: &HistoryPlan) -> Vec<(String, u64)> {
        let mut rows: HashMap<String, u64> = cached
            .iter()
            .filter(|i| !plan.delete.contains(&i.id))
            .map(|i| (i.id.clone(), i.seq))
            .collect();
        for w in &plan.write {
            rows.insert(w.id.clone(), w.seq);
        }
        let mut rows: Vec<_> = rows.into_iter().collect();
        rows.sort_by_key(|(_, seq)| *seq);
        assert!(
            rows.windows(2).all(|w| w[0].1 < w[1].1),
            "unique numbers: {rows:?}"
        );
        rows
    }
    fn ids(rows: &[(String, u64)]) -> Vec<&str> {
        rows.iter().map(|(id, _)| id.as_str()).collect()
    }

    const M: i64 = 60_000;

    #[test]
    fn work_before_between_and_after_hub_turns_is_added_once_and_in_order() {
        let cached = [
            user("it_1", "turn_A", 1, 100 * M, "continue"),
            tool("toolu_1", "turn_A", 2, 101 * M),
            says("it_2", "turn_A", 3, 102 * M, "done  one"),
            user("it_3", "turn_B", 4, 200 * M, "check this"),
            says("it_4", "turn_B", 5, 201 * M, "done two"),
        ];
        let turns = [
            turn("turn_A", 1, 100 * M, 102 * M),
            turn("turn_B", 2, 200 * M, 201 * M),
        ];
        let history = vec![
            user("cld_0", "turn_1", 1, 50 * M, "start"),
            user("cld_1", "turn_2", 2, 100 * M + 20, "continue"),
            tool("toolu_1", "turn_2", 3, 101 * M),
            // Not shown live (the harness only writes it down): belongs to the Hub's turn all the same.
            says("cld_x", "turn_2", 4, 101 * M + 5, "hidden"),
            says("cld_2", "turn_2", 5, 102 * M - 9, "done one\n"),
            user("cld_3", "turn_3", 6, 150 * M, "continue"),
            says("cld_4", "turn_3", 7, 151 * M, "between"),
            user("cld_5", "turn_4", 8, 200 * M, "check this\n\n@src/lib.rs"),
            says("cld_6", "turn_4", 9, 201 * M, "done two"),
            user("cld_7", "turn_5", 10, 300 * M, "check this"),
            says("cld_8", "turn_5", 11, 301 * M, "done two"),
        ];
        let plan = plan_history_merge(history.clone(), &cached, &turns, 0, true);
        let rows = apply(&cached, &plan);
        assert_eq!(
            ids(&rows),
            [
                "cld_0", "it_1", "toolu_1", "it_2", "cld_3", "cld_4", "it_3", "it_4", "cld_7",
                "cld_8"
            ]
        );
        for id in ["cld_1", "toolu_1", "cld_x", "cld_2", "cld_5", "cld_6"] {
            assert!(plan.hub_made.contains(id), "{id}");
        }
        assert_eq!(plan.hub_made.len(), 6);
        // A page cursor at the Hub's second message still points at it.
        let new_seq = rows.iter().find(|(id, _)| id == "it_3").unwrap().1;
        assert_eq!(plan.remap.map_before(4), new_seq);

        // Reading the same source again changes nothing.
        let mut now: Vec<Item> = cached.to_vec();
        for w in &plan.write {
            match now.iter_mut().find(|i| i.id == w.id) {
                Some(slot) => *slot = w.clone(),
                None => now.push(w.clone()),
            }
        }
        now.sort_by_key(|i| i.seq);
        let again = plan_history_merge(history, &now, &turns, 0, true);
        assert!(again.write.is_empty(), "{:?}", again.write);
    }

    #[test]
    fn appended_work_leaves_existing_rows_alone() {
        let cached = [
            user("it_1", "turn_A", 7, 100 * M, "go"),
            says("it_2", "turn_A", 9, 101 * M, "ok"),
        ];
        let turns = [turn("turn_A", 1, 100 * M, 101 * M)];
        let history = vec![
            user("cld_1", "turn_1", 1, 100 * M, "go"),
            says("cld_2", "turn_1", 2, 101 * M, "ok"),
            user("cld_3", "turn_2", 3, 110 * M, "go"),
        ];
        let plan = plan_history_merge(history, &cached, &turns, 0, true);
        assert_eq!(plan.write.len(), 1);
        assert_eq!(
            (plan.write[0].id.as_str(), plan.write[0].seq),
            ("cld_3", 10)
        );
    }

    #[test]
    fn copies_left_by_an_earlier_replay_are_removed() {
        let cached = [
            user("it_1", "turn_A", 1, 100 * M, "go"),
            says("it_2", "turn_A", 2, 101 * M, "ok"),
            user("cld_1", "turn_1", 3, 100 * M, "go"),
            says("cld_2", "turn_1", 4, 101 * M, "ok"),
            user("cld_3", "turn_2", 5, 105 * M, "go"),
        ];
        let turns = [turn("turn_A", 1, 100 * M, 101 * M)];
        let history = vec![
            user("cld_1", "turn_1", 1, 100 * M, "go"),
            says("cld_2", "turn_1", 2, 101 * M, "ok"),
            user("cld_3", "turn_2", 3, 105 * M, "go"),
        ];
        let plan = plan_history_merge(history, &cached, &turns, 0, true);
        assert_eq!(ids(&apply(&cached, &plan)), ["it_1", "it_2", "cld_3"]);
    }

    #[test]
    fn rewound_and_untimed_items_do_not_come_back_or_double() {
        let cached = [user("it_1", "turn_A", 1, 100 * M, "go")];
        let turns = [turn("turn_A", 1, 100 * M, 101 * M)];
        let history = vec![
            user("cld_1", "turn_1", 1, 100 * M, "go"),
            user("cld_2", "turn_2", 2, 120 * M, "taken back"),
            user("cld_3", "turn_3", 3, 140 * M, "later"),
        ];
        let plan = plan_history_merge(history, &cached, &turns, 130 * M, true);
        assert_eq!(ids(&apply(&cached, &plan)), ["it_1", "cld_3"]);

        let untimed = vec![
            user("a", "turn_1", 1, 0, "older than the cache"),
            user("b", "turn_2", 2, 0, "go"),
            user("c", "turn_3", 3, 0, "new"),
        ];
        let plan = plan_history_merge(untimed, &cached, &turns, 0, true);
        assert_eq!(ids(&apply(&cached, &plan)), ["it_1", "c"]);
    }

    #[test]
    fn open_items_are_closed_only_when_nothing_drives_the_session() {
        let mut open = tool("toolu_9", "turn_A", 2, 100 * M);
        open.status = ItemStatus::Running;
        let cached = [user("it_1", "turn_A", 1, 100 * M, "go"), open];
        let turns = [turn("turn_A", 1, 100 * M, 101 * M)];
        let history = vec![user("cld_1", "turn_1", 1, 100 * M, "go")];
        let idle = plan_history_merge(history.clone(), &cached, &turns, 0, true);
        assert_eq!(idle.write[0].status, ItemStatus::Cancelled);
        let busy = plan_history_merge(history, &cached, &turns, 0, false);
        assert!(busy.write.is_empty());
    }
}
