//! Shared pieces of the spectate (watch) path (B14 / C04).

use crate::{AdapterEvent, EventSink};
use hub_proto::{Item, ItemStatus};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};

/// Pushes an item whenever its *content* changes, not only the first time its id is seen.
///
/// A tool call is first written without a result and gets its output (or failure) later under
/// the same id; de-duplicating by id alone dropped that later version, so the timeline kept a
/// "done" call with no output. Each id remembers a hash of what was last pushed:
/// - first sight of a running item → `ItemStarted`;
/// - a changed running item (more output) → `ItemStarted` again (the Hub upserts by id);
/// - a finished, failed or cancelled version → `ItemCompleted`;
/// - an unchanged version → nothing.
#[derive(Debug, Default)]
pub struct WatchEmitter {
    versions: HashMap<String, u64>,
}

impl WatchEmitter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Forget everything (the watched file was replaced or truncated).
    pub fn clear(&mut self) {
        self.versions.clear();
    }

    /// The event to push for `item`, or `None` when this exact version was already pushed.
    pub fn event_for(&mut self, item: Item) -> Option<AdapterEvent> {
        let version = content_version(&item);
        if self.versions.insert(item.id.clone(), version) == Some(version) {
            return None;
        }
        Some(if item.status == ItemStatus::Running {
            AdapterEvent::ItemStarted { item }
        } else {
            AdapterEvent::ItemCompleted { item }
        })
    }

    /// Sends `item` to `sink` if it changed; returns whether anything was sent.
    pub fn push(&mut self, sink: &EventSink, item: Item) -> bool {
        match self.event_for(item) {
            Some(ev) => {
                let _ = sink.send(ev);
                true
            }
            None => false,
        }
    }
}

/// Hash of everything the timeline shows for an item. `seq` is left out: the Hub assigns it.
fn content_version(item: &Item) -> u64 {
    let mut h = DefaultHasher::new();
    let bytes = serde_json::to_vec(&(&item.turn, item.ts, item.status, &item.agent, &item.payload))
        .unwrap_or_default();
    bytes.hash(&mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hub_proto::{ItemPayload, ToolCategory, ToolOutput};

    fn tool(status: ItemStatus, out: Option<&str>) -> Item {
        Item {
            id: "call_1".into(),
            turn: "turn_1".into(),
            seq: 1,
            ts: 5,
            status,
            agent: None,
            payload: ItemPayload::Tool {
                category: ToolCategory::Command,
                name: "exec".into(),
                verb_key: "tool.run".into(),
                target: "ls".into(),
                output: out.map(|t| ToolOutput {
                    text: t.into(),
                    truncated: false,
                    blob: None,
                }),
                stats: None,
                images: None,
            },
        }
    }

    #[test]
    fn start_result_and_failure_are_distinct_versions() {
        let mut em = WatchEmitter::new();
        assert!(matches!(
            em.event_for(tool(ItemStatus::Running, None)),
            Some(AdapterEvent::ItemStarted { .. })
        ));
        // Replaying the same version (seq differs) sends nothing.
        let mut again = tool(ItemStatus::Running, None);
        again.seq = 9;
        assert!(em.event_for(again).is_none());
        match em.event_for(tool(ItemStatus::Done, Some("a.txt"))) {
            Some(AdapterEvent::ItemCompleted { item }) => assert_eq!(item.status, ItemStatus::Done),
            other => panic!("unexpected {other:?}"),
        }
        assert!(
            em.event_for(tool(ItemStatus::Done, Some("a.txt")))
                .is_none()
        );
        assert!(matches!(
            em.event_for(tool(ItemStatus::Failed, Some("boom"))),
            Some(AdapterEvent::ItemCompleted { .. })
        ));
    }
}
