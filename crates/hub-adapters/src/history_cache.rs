//! Parsed session histories, kept so that paging through a long one (transcripts of more than
//! 100 MB exist) does not read and parse the whole file for every page.

use crate::common::FileSignature;
use crate::{AdapterError, AdapterResult, HistoryPage, PageReq};
use hub_proto::Item;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// Everything the parse depended on; a change in any of it makes the entry stale.
pub type HistoryKey = Vec<(PathBuf, FileSignature)>;

struct Entry {
    native_id: String,
    key: HistoryKey,
    items: Arc<Vec<Item>>,
    bytes: usize,
}

pub struct HistoryCache {
    max_bytes: usize,
    /// Most recently used last.
    entries: Mutex<VecDeque<Entry>>,
}

impl Default for HistoryCache {
    fn default() -> Self {
        Self::with_max_bytes(64 * 1024 * 1024)
    }
}

impl HistoryCache {
    pub fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            entries: Mutex::new(VecDeque::new()),
        }
    }

    pub fn get(&self, native_id: &str, key: &HistoryKey) -> Option<Arc<Vec<Item>>> {
        let mut entries = self.entries.lock().unwrap();
        let pos = entries.iter().position(|e| e.native_id == native_id)?;
        let entry = entries.remove(pos)?;
        if entry.key != *key {
            return None;
        }
        let items = Arc::clone(&entry.items);
        entries.push_back(entry);
        Some(items)
    }

    pub fn put(&self, native_id: &str, key: HistoryKey, items: Arc<Vec<Item>>) {
        let bytes = approx_bytes(&items);
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|e| e.native_id != native_id);
        if bytes > self.max_bytes {
            return;
        }
        let mut total: usize = entries.iter().map(|e| e.bytes).sum();
        while total + bytes > self.max_bytes {
            let Some(old) = entries.pop_front() else {
                break;
            };
            total -= old.bytes;
        }
        entries.push_back(Entry {
            native_id: native_id.to_string(),
            key,
            items,
            bytes,
        });
    }

    /// The history from the cache, or from `parse` on a blocking thread. `key` is taken before the
    /// parse, so a file that grows meanwhile is parsed again next time.
    pub async fn read(
        self: &Arc<Self>,
        native_id: &str,
        page: PageReq,
        find: impl FnOnce() -> Option<(PathBuf, HistoryKey)> + Send + 'static,
        parse: impl FnOnce(&std::path::Path) -> AdapterResult<Vec<Item>> + Send + 'static,
    ) -> AdapterResult<HistoryPage> {
        let cache = Arc::clone(self);
        let id = native_id.to_string();
        tokio::task::spawn_blocking(move || {
            let (path, key) = find().ok_or_else(|| AdapterError::NotFound(id.clone()))?;
            let items = match cache.get(&id, &key) {
                Some(items) => items,
                None => {
                    let items = Arc::new(parse(&path)?);
                    cache.put(&id, key, Arc::clone(&items));
                    items
                }
            };
            Ok(page_of(&items, &page))
        })
        .await
        .map_err(|e| AdapterError::Internal(format!("history task failed: {e}")))?
    }
}

/// The newest `limit` items below `before`, copying only those.
pub fn page_of(items: &[Item], page: &PageReq) -> HistoryPage {
    let limit = if page.limit == 0 { 200 } else { page.limit };
    let wanted = |it: &&Item| page.before.is_none_or(|b| it.seq < b);
    let mut out: Vec<Item> = items
        .iter()
        .rev()
        .filter(wanted)
        .take(limit)
        .cloned()
        .collect();
    out.reverse();
    let more = items.iter().rev().filter(wanted).nth(limit).is_some();
    HistoryPage { items: out, more }
}

fn approx_bytes(items: &[Item]) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    for item in items {
        let _ = serde_json::to_writer(&mut count, item);
    }
    count.0 + std::mem::size_of_val(items)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hub_proto::{ItemPayload, ItemStatus};

    fn items(n: u64, text: &str) -> Arc<Vec<Item>> {
        Arc::new(
            (1..=n)
                .map(|seq| Item {
                    id: format!("i{seq}"),
                    turn: "t".into(),
                    seq,
                    ts: 0,
                    status: ItemStatus::Done,
                    agent: None,
                    payload: ItemPayload::Assistant { text: text.into() },
                })
                .collect(),
        )
    }

    fn key(len: u64) -> HistoryKey {
        vec![(PathBuf::from("/x"), (len, 1, None))]
    }

    #[test]
    fn paging_keeps_order_and_says_whether_more_is_left() {
        let all = items(10, "x");
        let seqs = |p: &HistoryPage| p.items.iter().map(|i| i.seq).collect::<Vec<_>>();
        let p = page_of(
            &all,
            &PageReq {
                before: None,
                limit: 3,
            },
        );
        assert_eq!((seqs(&p), p.more), (vec![8, 9, 10], true));
        let p = page_of(
            &all,
            &PageReq {
                before: Some(4),
                limit: 3,
            },
        );
        assert_eq!((seqs(&p), p.more), (vec![1, 2, 3], false));
    }

    #[test]
    fn a_changed_file_misses_and_memory_stays_bounded() {
        let cache = HistoryCache::with_max_bytes(6000);
        cache.put("a", key(1), items(2, &"x".repeat(1000)));
        assert!(cache.get("a", &key(1)).is_some());
        assert!(cache.get("a", &key(2)).is_none());
        for id in ["a", "b", "c", "d"] {
            cache.put(id, key(1), items(2, &"x".repeat(1000)));
        }
        assert!(cache.get("a", &key(1)).is_none(), "oldest dropped");
        assert!(cache.get("d", &key(1)).is_some());
        cache.put("huge", key(1), items(2, &"x".repeat(9000)));
        assert!(cache.get("huge", &key(1)).is_none());
        assert!(cache.get("d", &key(1)).is_some());
    }

    #[tokio::test]
    async fn an_unchanged_history_is_parsed_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let cache = Arc::new(HistoryCache::default());
        let parses = Arc::new(AtomicUsize::new(0));
        for (len, want) in [(1, 1), (1, 1), (2, 2)] {
            let n = Arc::clone(&parses);
            cache
                .read(
                    "a",
                    PageReq::default(),
                    move || Some((PathBuf::from("/x"), key(len))),
                    move |_| {
                        n.fetch_add(1, Ordering::SeqCst);
                        Ok(items(3, "x").to_vec())
                    },
                )
                .await
                .unwrap();
            assert_eq!(parses.load(Ordering::SeqCst), want);
        }
    }
}
