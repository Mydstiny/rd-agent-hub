use crate::error::HubResult;
use crate::probe::REAL_HARNESSES;
use crate::runtime::HubRuntime;
use crate::storage::{Database, now_ms};
use chrono::{Duration as ChronoDuration, Local};
use hub_proto::{
    EventKind, HarnessId, NoticeCode, NoticeLevel, Quota, QuotaReadParams, QuotaReadResult,
    QuotaState, QuotaUpdatedEvent, QuotaUsage, SessionStatus,
};
use serde_json::json;
use std::collections::HashMap;
use std::time::{Duration, Instant};

const QUOTA_REFRESH_MIN_INTERVAL: Duration = Duration::from_secs(60);

/// Returns today's calendar date in the host's local timezone (`YYYY-MM-DD`).
pub fn local_day_string() -> String {
    Local::now().date_naive().format("%Y-%m-%d").to_string()
}

/// Aggregates local `usage_daily` into a 7-day `QuotaUsage` summary for a harness
/// using the host's local timezone calendar dates (03-hub.md section 11).
pub fn aggregate_usage_7d(db: &Database, harness: HarnessId) -> HubResult<Option<QuotaUsage>> {
    let today = Local::now().date_naive();
    let mut days = Vec::with_capacity(7);
    for offset in (0..7).rev() {
        let d = today - ChronoDuration::days(offset);
        days.push(d.format("%Y-%m-%d").to_string());
    }

    let rows = db.list_daily_usage(harness, &days[0])?;
    if rows.is_empty() {
        return Ok(None);
    }

    let by_day: HashMap<String, (u64, f64)> = rows
        .into_iter()
        .map(|(day, tokens, cost)| (day, (tokens, cost)))
        .collect();

    let mut daily = Vec::with_capacity(7);
    for day in &days {
        let (toks, _) = by_day.get(day).copied().unwrap_or((0, 0.0));
        daily.push(toks);
    }
    let today_key = days.last().unwrap();
    let (tokens_today, cost_today) = by_day.get(today_key).copied().unwrap_or((0, 0.0));

    Ok(Some(QuotaUsage {
        tokens_today,
        cost_today: if cost_today > 0.0 {
            Some((cost_today * 10_000.0).round() / 10_000.0)
        } else {
            None
        },
        currency: if cost_today > 0.0 {
            Some("USD".to_string())
        } else {
            None
        },
        daily,
    }))
}

/// Enriches a persisted or newly fetched `Quota` with local 7-day usage ledger data.
pub fn enrich_quota_with_usage(db: &Database, mut quota: Quota) -> HubResult<Quota> {
    if let Some(usage) = aggregate_usage_7d(db, quota.harness)? {
        quota.usage = Some(usage);
    }
    if quota.windows.is_empty() && quota.usage.is_some() && quota.state == QuotaState::Unavailable {
        quota.state = QuotaState::Ok;
    }
    Ok(quota)
}

impl HubRuntime {
    /// Lists all persisted quotas merged with local `usage_daily` 7-day ledger data.
    pub fn list_enriched_quotas(&self, filter_harness: Option<HarnessId>) -> HubResult<Vec<Quota>> {
        let mut quotas_by_harness: HashMap<HarnessId, Quota> = self
            .db
            .list_quotas()?
            .into_iter()
            .map(|q| (q.harness, q))
            .collect();

        let mut harnesses_to_check: Vec<HarnessId> = match filter_harness {
            Some(h) => vec![h],
            None => REAL_HARNESSES.to_vec(),
        };
        if filter_harness.is_none()
            && self.adapters.contains_key(&HarnessId::Echo)
            && !harnesses_to_check.contains(&HarnessId::Echo)
        {
            harnesses_to_check.push(HarnessId::Echo);
        }

        for h in harnesses_to_check {
            if let Some(existing) = quotas_by_harness.remove(&h) {
                let enriched = enrich_quota_with_usage(&self.db, existing)?;
                quotas_by_harness.insert(h, enriched);
            } else if let Some(usage) = aggregate_usage_7d(&self.db, h)? {
                quotas_by_harness.insert(
                    h,
                    Quota {
                        harness: h,
                        plan: None,
                        updated_at: now_ms(),
                        windows: Vec::new(),
                        usage: Some(usage),
                        state: QuotaState::Ok,
                        limited: None,
                    },
                );
            }
        }

        let mut quotas: Vec<Quota> = quotas_by_harness
            .into_values()
            .filter(|q| filter_harness.is_none_or(|h| q.harness == h))
            .filter(|q| {
                q.harness != HarnessId::Echo || self.adapters.contains_key(&HarnessId::Echo)
            })
            .collect();
        quotas.sort_by_key(|q| format!("{:?}", q.harness));
        Ok(quotas)
    }

    /// Passively refreshes quotas across all registered adapters (called every 10 min when clients connected).
    pub async fn refresh_all_quotas_passive(&self) {
        for adapter in self.adapters.values() {
            if let Ok(snap) = adapter.quota().await {
                let _ = self.record_quota_snapshot(snap.quota).await;
            }
        }
    }

    /// Handles `quota.read` (02-protocol.md section 8.1, 03-hub.md section 11).
    /// Passive only: never reads credential files or sends LLM prompts.
    pub(crate) async fn handle_quota_read(
        &self,
        params: QuotaReadParams,
    ) -> HubResult<QuotaReadResult> {
        if params.refresh.unwrap_or(false) {
            let targets: Vec<HarnessId> = match params.harness {
                Some(h) => vec![h],
                None => self.adapters.keys().copied().collect(),
            };
            for h in targets {
                let should_refresh = {
                    let mut map = self.quota_refresh_at.lock().unwrap();
                    let now = Instant::now();
                    match map.get(&h) {
                        Some(&prev) if now.duration_since(prev) < QUOTA_REFRESH_MIN_INTERVAL => {
                            false
                        }
                        _ => {
                            map.insert(h, now);
                            true
                        }
                    }
                };
                if should_refresh
                    && let Some(adapter) = self.adapters.get(&h)
                    && let Ok(snap) = adapter.quota().await
                {
                    self.record_quota_snapshot(snap.quota).await?;
                }
            }
        }

        let quotas = self.list_enriched_quotas(params.harness)?;
        Ok(QuotaReadResult { quotas })
    }

    /// Persists an updated quota snapshot, broadcasts `quota.updated`, and emits
    /// `usage_limited` notices on running sessions if rate-limited.
    pub async fn record_quota_snapshot(&self, quota: Quota) -> HubResult<()> {
        let enriched = enrich_quota_with_usage(&self.db, quota)?;
        let limited = enriched.limited.clone();
        let harness = enriched.harness;
        self.db.upsert_quota(&enriched)?;
        self.publish_event(
            EventKind::QuotaUpdated,
            None,
            serde_json::to_value(QuotaUpdatedEvent { quota: enriched })?,
        )?;

        if let Some(lim) = limited {
            let running_sids: Vec<String> = {
                let map = self.sessions.managed.lock().await;
                map.values()
                    .filter(|m| {
                        m.harness == harness
                            && m.state.lock().unwrap().summary.status == SessionStatus::Running
                    })
                    .map(|m| m.sid.clone())
                    .collect()
            };
            for sid in running_sids {
                let _ = self.emit_notice_item(
                    &sid,
                    "",
                    NoticeLevel::Warn,
                    NoticeCode::UsageLimited,
                    Some(json!({ "resetsAt": lim.resets_at })),
                );
            }
        }
        Ok(())
    }
}
