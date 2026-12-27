use crate::error::HubResult;
use crate::probe::REAL_HARNESSES;
use crate::runtime::HubRuntime;
use crate::storage::{Database, now_ms};
use crate::usage_scanner::LocalHarnessStats;
use chrono::{Duration as ChronoDuration, Local};
use hub_proto::{
    EventKind, HarnessId, NoticeCode, NoticeLevel, Quota, QuotaReadParams, QuotaReadResult,
    QuotaState, QuotaUpdatedEvent, QuotaUsage, SessionStatus,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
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
    let mut cost_7d = 0.0_f64;
    for day in &days {
        let (toks, cost) = by_day.get(day).copied().unwrap_or((0, 0.0));
        daily.push(toks);
        cost_7d += cost;
    }
    let today_key = days.last().unwrap();
    let (tokens_today, cost_today) = by_day.get(today_key).copied().unwrap_or((0, 0.0));
    let tokens_7d: u64 = daily.iter().copied().sum();
    let any_cost = cost_today > 0.0 || cost_7d > 0.0;

    Ok(Some(QuotaUsage {
        tokens_today,
        cost_today: if cost_today > 0.0 {
            Some((cost_today * 10_000.0).round() / 10_000.0)
        } else {
            None
        },
        cost_7d: if cost_7d > 0.0 {
            Some((cost_7d * 10_000.0).round() / 10_000.0)
        } else {
            None
        },
        cost_30d: None,
        currency: if any_cost {
            Some("USD".to_string())
        } else {
            None
        },
        daily,
        tokens_7d: (tokens_7d > 0).then_some(tokens_7d),
        tokens_30d: None,
        cache_hit_percent: None,
        requests_7d: None,
        sessions_7d: None,
        models: None,
    }))
}

fn merge_usage(
    db_usage: Option<QuotaUsage>,
    local_usage: Option<QuotaUsage>,
) -> Option<QuotaUsage> {
    match (db_usage, local_usage) {
        (None, None) => None,
        (Some(d), None) => Some(d),
        (None, Some(l)) => Some(l),
        (Some(d), Some(mut l)) => {
            let len = l.daily.len().max(d.daily.len());
            let mut merged_daily = vec![0u64; len];
            for (i, slot) in merged_daily.iter_mut().enumerate() {
                let a = l.daily.get(i).copied().unwrap_or(0);
                let b = d.daily.get(i).copied().unwrap_or(0);
                *slot = a.max(b);
            }
            let sum_7d: u64 = merged_daily.iter().copied().sum();
            l.tokens_today = l.tokens_today.max(d.tokens_today);
            let pick_max = |a: Option<f64>, b: Option<f64>| match (a, b) {
                (Some(x), Some(y)) => Some(x.max(y)),
                (Some(x), None) => Some(x),
                (None, Some(y)) => Some(y),
                (None, None) => None,
            };
            l.cost_today = pick_max(l.cost_today, d.cost_today);
            l.cost_7d = pick_max(l.cost_7d, d.cost_7d);
            if let Some(c7) = l.cost_7d {
                l.cost_30d = Some(l.cost_30d.unwrap_or(0.0).max(c7));
            }
            if l.currency.is_none()
                && (l.cost_today.is_some() || l.cost_7d.is_some() || l.cost_30d.is_some())
            {
                l.currency = d.currency.or_else(|| Some("USD".to_string()));
            }
            l.daily = merged_daily;
            l.tokens_7d = Some(l.tokens_7d.unwrap_or(0).max(sum_7d));
            if let Some(t30) = l.tokens_30d {
                l.tokens_30d = Some(t30.max(sum_7d));
            }
            Some(l)
        }
    }
}

/// Enriches a persisted or newly fetched `Quota` with local 7-day usage ledger data
/// and optional passive local session log stats (CCS-style model breakdown).
pub fn enrich_quota_with_usage(db: &Database, quota: Quota) -> HubResult<Quota> {
    enrich_quota_with_sources(db, quota, None)
}

pub fn enrich_quota_with_sources(
    db: &Database,
    mut quota: Quota,
    local: Option<LocalHarnessStats>,
) -> HubResult<Quota> {
    let db_usage = aggregate_usage_7d(db, quota.harness)?;
    let (local_usage, fb_plan, fb_windows, fb_updated) = match local {
        Some(st) => (
            st.usage,
            st.fallback_plan,
            st.fallback_windows,
            st.fallback_updated_at,
        ),
        None => (None, None, Vec::new(), None),
    };

    if let Some(merged) = merge_usage(db_usage, local_usage) {
        quota.usage = Some(merged);
    }

    if quota.windows.is_empty() && !fb_windows.is_empty() {
        quota.windows = fb_windows;
        if quota.plan.is_none() {
            quota.plan = fb_plan;
        }
        if let Some(ts) = fb_updated {
            quota.updated_at = quota.updated_at.max(ts);
        }
        if quota.state != QuotaState::Ok {
            quota.state = QuotaState::Ok;
        }
    } else if quota.windows.is_empty()
        && quota.usage.is_some()
        && matches!(quota.state, QuotaState::Unavailable | QuotaState::NeedsRun)
    {
        quota.state = QuotaState::Ok;
    }

    Ok(quota)
}

impl HubRuntime {
    /// Runs the passive local log usage scanner on a blocking thread when enabled.
    pub async fn refresh_local_usage_stats(&self, force: bool) {
        if self.tuning.skip_login_env_capture || !self.tuning.enable_local_usage_scan {
            return;
        }
        let scanner = Arc::clone(&self.usage_scanner);
        let scanned = tokio::task::spawn_blocking(move || scanner.scan_blocking(force)).await;
        if let Ok(stats_map) = scanned
            && !stats_map.is_empty()
        {
            self.notify_ui_changed();
        }
    }

    /// Lists all persisted quotas merged with local `usage_daily` 7-day ledger data
    /// and passive local session log model/token statistics.
    pub fn list_enriched_quotas(&self, filter_harness: Option<HarnessId>) -> HubResult<Vec<Quota>> {
        let mut quotas_by_harness: HashMap<HarnessId, Quota> = self
            .db
            .list_quotas()?
            .into_iter()
            .map(|q| (q.harness, q))
            .collect();

        let local_map =
            if !self.tuning.skip_login_env_capture && self.tuning.enable_local_usage_scan {
                self.usage_scanner.cached_snapshot()
            } else {
                HashMap::new()
            };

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
            let local_stats = local_map.get(&h).cloned();
            if let Some(existing) = quotas_by_harness.remove(&h) {
                let enriched = enrich_quota_with_sources(&self.db, existing, local_stats)?;
                quotas_by_harness.insert(h, enriched);
            } else {
                let placeholder = Quota {
                    harness: h,
                    plan: None,
                    updated_at: now_ms(),
                    windows: Vec::new(),
                    usage: None,
                    state: QuotaState::Unavailable,
                    limited: None,
                    reason: None,
                };
                let enriched = enrich_quota_with_sources(&self.db, placeholder, local_stats)?;
                if enriched.usage.is_some() || !enriched.windows.is_empty() {
                    quotas_by_harness.insert(h, enriched);
                }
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
        self.refresh_local_usage_stats(true).await;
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
        let want_refresh = params.refresh.unwrap_or(false);
        self.refresh_local_usage_stats(want_refresh).await;

        if want_refresh {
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
        let local_stats =
            if !self.tuning.skip_login_env_capture && self.tuning.enable_local_usage_scan {
                self.usage_scanner.cached_for(quota.harness)
            } else {
                None
            };
        let enriched = enrich_quota_with_sources(&self.db, quota, local_stats)?;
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
