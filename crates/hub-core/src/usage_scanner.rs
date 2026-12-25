//! Passive, read-only local session log scanner for per-harness model & token statistics.
//!
//! Strictly obeys the no-credential boundary: reads only public local transcript/session files
//! produced by installed harnesses (`~/.claude/projects`, `~/.codex/sessions`, `~/.pi`,
//! `~/.dsh/sessions`, `~/.gemini/antigravity/brain`), never touches credential stores, keychains,
//! or network endpoints, and never retains conversation text.

use chrono::{DateTime, Duration as ChronoDuration, Local, NaiveDate, TimeZone, Utc};
use hub_proto::{HarnessId, QuotaModelUsage, QuotaUsage, QuotaWindow, QuotaWindowKind};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_SCAN_AGE_DAYS: i64 = 30;
const SCAN_CACHE_TTL: Duration = Duration::from_secs(45);
const MAX_FILES_PER_HARNESS: usize = 600;
const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
const MAX_MODELS_RETURNED: usize = 12;

/// Configurable roots for testing or overriding default user home directories.
#[derive(Debug, Clone, Default)]
pub struct UsageScanRoots {
    pub claude_projects: Option<PathBuf>,
    pub codex_home: Option<PathBuf>,
    pub pi_home: Option<PathBuf>,
    pub dsh_sessions: Option<PathBuf>,
    pub agy_brain: Option<PathBuf>,
    pub workbuddy_projects: Option<PathBuf>,
}

impl UsageScanRoots {
    pub fn default_os() -> Self {
        let home = dirs::home_dir();
        let codex_home = std::env::var_os("CODEX_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| home.as_ref().map(|h| h.join(".codex")));
        let agy_brain = std::env::var_os("ANTIGRAVITY_APP_DATA_DIR")
            .filter(|v| !v.is_empty())
            .map(|p| PathBuf::from(p).join("brain"))
            .or_else(|| {
                home.as_ref()
                    .map(|h| h.join(".gemini").join("antigravity").join("brain"))
            });
        Self {
            claude_projects: home.as_ref().map(|h| h.join(".claude").join("projects")),
            codex_home,
            pi_home: home.as_ref().map(|h| h.join(".pi")),
            dsh_sessions: home.as_ref().map(|h| h.join(".dsh").join("sessions")),
            agy_brain,
            workbuddy_projects: home.as_ref().map(|h| h.join(".workbuddy").join("projects")),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct ModelPricing {
    input_per_m: f64,
    output_per_m: f64,
    cache_read_per_m: f64,
    cache_write_per_m: f64,
}

impl ModelPricing {
    const fn new(input: f64, output: f64, cache_read: f64, cache_write: f64) -> Self {
        Self {
            input_per_m: input,
            output_per_m: output,
            cache_read_per_m: cache_read,
            cache_write_per_m: cache_write,
        }
    }
}

/// Public API per-million-token pricing table (USD) used to convert subscription/local token usage
/// into equivalent API cost. Combines built-in public rates with optional local `~/.cc-switch/model-pricing.json`.
#[derive(Debug, Clone)]
struct PricingTable {
    rates: HashMap<String, ModelPricing>,
}

impl PricingTable {
    fn load() -> Self {
        let mut rates: HashMap<String, ModelPricing> = HashMap::new();
        let builtins: &[(&str, ModelPricing)] = &[
            // Anthropic Claude
            ("claude-fable-5-2", ModelPricing::new(8.0, 40.0, 0.2, 10.0)),
            (
                "claude-fable-5-1",
                ModelPricing::new(10.0, 50.0, 0.25, 12.5),
            ),
            ("claude-fable-5", ModelPricing::new(10.0, 50.0, 1.0, 12.5)),
            ("claude-opus-5-5", ModelPricing::new(4.0, 20.0, 0.2, 5.0)),
            ("claude-opus-5", ModelPricing::new(5.0, 25.0, 0.5, 6.25)),
            ("claude-opus-4-6", ModelPricing::new(5.0, 25.0, 0.5, 6.25)),
            ("claude-opus-4-5", ModelPricing::new(5.0, 25.0, 0.5, 6.25)),
            ("claude-opus-4-1", ModelPricing::new(15.0, 75.0, 1.5, 18.75)),
            ("claude-opus-4", ModelPricing::new(15.0, 75.0, 1.5, 18.75)),
            ("claude-sonnet-5-5", ModelPricing::new(2.0, 10.0, 0.1, 2.5)),
            ("claude-sonnet-5", ModelPricing::new(2.0, 10.0, 0.2, 2.5)),
            ("claude-sonnet-4-6", ModelPricing::new(3.0, 15.0, 0.3, 3.75)),
            ("claude-sonnet-4-5", ModelPricing::new(3.0, 15.0, 0.3, 3.75)),
            ("claude-sonnet-4", ModelPricing::new(3.0, 15.0, 0.3, 3.75)),
            ("claude-haiku-5-5", ModelPricing::new(0.1, 0.5, 0.01, 0.125)),
            ("claude-haiku-4-5", ModelPricing::new(1.0, 5.0, 0.1, 1.25)),
            ("claude-3-5-haiku", ModelPricing::new(0.8, 4.0, 0.08, 1.0)),
            // OpenAI GPT / Codex
            ("gpt-6.2-sol", ModelPricing::new(2.0, 10.0, 0.1, 2.5)),
            ("gpt-6.2-astra", ModelPricing::new(8.0, 40.0, 0.4, 10.0)),
            ("gpt-6.1-sol", ModelPricing::new(2.0, 10.0, 0.1, 2.5)),
            ("gpt-6.1-terra", ModelPricing::new(1.0, 5.0, 0.05, 1.25)),
            ("gpt-6-sol", ModelPricing::new(2.0, 10.0, 0.2, 2.5)),
            ("gpt-6-astra", ModelPricing::new(10.0, 50.0, 1.0, 12.5)),
            ("gpt-6-luna", ModelPricing::new(0.1, 0.5, 0.01, 0.125)),
            ("gpt-reserve", ModelPricing::new(2.0, 10.0, 0.1, 2.5)),
            ("codex-auto-review", ModelPricing::new(1.0, 5.0, 0.05, 1.25)),
            ("gpt-5.6", ModelPricing::new(4.0, 20.0, 0.4, 5.0)),
            ("gpt-5.4", ModelPricing::new(2.5, 15.0, 0.25, 2.5)),
            ("gpt-5.3-codex", ModelPricing::new(1.75, 14.0, 0.175, 1.75)),
            ("gpt-5.2-codex", ModelPricing::new(1.75, 14.0, 0.175, 1.75)),
            ("gpt-5.2", ModelPricing::new(1.75, 14.0, 0.175, 1.75)),
            ("gpt-5.1-codex", ModelPricing::new(1.25, 10.0, 0.125, 1.25)),
            ("gpt-5-codex", ModelPricing::new(1.25, 10.0, 0.125, 1.25)),
            ("gpt-5-mini", ModelPricing::new(0.25, 2.0, 0.025, 0.25)),
            ("gpt-5-nano", ModelPricing::new(0.05, 0.4, 0.005, 0.05)),
            ("gpt-5", ModelPricing::new(1.25, 10.0, 0.125, 1.25)),
            ("o3", ModelPricing::new(2.0, 8.0, 0.5, 2.0)),
            ("o4-mini", ModelPricing::new(1.1, 4.4, 0.275, 1.1)),
            ("gpt-4.1", ModelPricing::new(2.0, 8.0, 0.5, 2.0)),
            ("gpt-4o", ModelPricing::new(2.5, 10.0, 1.25, 2.5)),
            // Google Gemini
            ("gemini-4-neon", ModelPricing::new(3.0, 15.0, 0.15, 0.0)),
            ("gemini-4-hydrogen", ModelPricing::new(1.5, 7.5, 0.075, 0.0)),
            ("gemini-4-argon", ModelPricing::new(2.0, 10.0, 0.1, 0.0)),
            ("gemini-4-carbon", ModelPricing::new(2.0, 10.0, 0.1, 0.0)),
            (
                "gemini-3.8-flash",
                ModelPricing::new(0.75, 3.75, 0.075, 0.0),
            ),
            (
                "gemini-3.7-flash",
                ModelPricing::new(0.75, 3.75, 0.075, 0.0),
            ),
            (
                "gemini-3.6-flash",
                ModelPricing::new(0.75, 3.75, 0.075, 0.0),
            ),
            (
                "gemini-3.5-flash-lite",
                ModelPricing::new(0.3, 2.5, 0.03, 0.0),
            ),
            ("gemini-3-pro", ModelPricing::new(2.0, 12.0, 0.2, 0.0)),
            ("gemini-2.5-pro", ModelPricing::new(1.25, 10.0, 0.125, 0.0)),
            ("gemini-2.5-flash", ModelPricing::new(0.3, 2.5, 0.03, 0.0)),
            // DeepSeek / Qwen / GLM / Kimi / Grok / MiniMax
            ("deepseek-v4-pro", ModelPricing::new(0.66, 1.98, 0.022, 0.0)),
            (
                "deepseek-v4-flash",
                ModelPricing::new(0.15, 0.6, 0.003, 0.0),
            ),
            ("deepseek-flash", ModelPricing::new(0.15, 0.6, 0.003, 0.0)),
            (
                "deepseek-reasoner",
                ModelPricing::new(0.55, 2.19, 0.14, 0.0),
            ),
            ("deepseek-chat", ModelPricing::new(0.27, 1.1, 0.07, 0.0)),
            ("glm-5.3", ModelPricing::new(1.4, 4.4, 0.26, 0.0)),
            ("glm-5.2", ModelPricing::new(1.4, 4.4, 0.26, 0.0)),
            ("glm-5.1", ModelPricing::new(1.4, 4.4, 0.26, 0.0)),
            ("glm-5.3-flash", ModelPricing::new(0.15, 0.5, 0.03, 0.0)),
            ("kimi-k3.1-pro", ModelPricing::new(2.0, 10.0, 0.2, 2.0)),
            ("kimi-k3", ModelPricing::new(3.0, 15.0, 0.3, 3.0)),
            ("kimi-k2.7-code", ModelPricing::new(0.95, 4.0, 0.19, 0.0)),
            ("qwen4-max", ModelPricing::new(1.5, 4.5, 0.075, 1.875)),
            ("qwen3.8-max", ModelPricing::new(2.0, 6.0, 0.25, 2.5)),
            ("qwen3.8-flash", ModelPricing::new(0.15, 0.47, 0.016, 0.2)),
            ("minimax-m3", ModelPricing::new(0.3137, 1.2549, 0.0627, 0.0)),
            ("minimax-m2.7", ModelPricing::new(0.3, 1.2, 0.06, 0.375)),
            ("grok-4.7", ModelPricing::new(2.0, 6.0, 0.5, 0.0)),
            ("grok-4.5", ModelPricing::new(2.0, 6.0, 0.3, 0.0)),
        ];
        for (k, v) in builtins {
            rates.insert((*k).to_string(), *v);
        }
        // Passively overlay non-secret public model pricing table if ~/.cc-switch/model-pricing.json exists.
        if let Some(home) = dirs::home_dir() {
            let p = home.join(".cc-switch").join("model-pricing.json");
            if let Ok(raw) = fs::read_to_string(&p)
                && let Ok(val) = serde_json::from_str::<Value>(&raw)
                && let Some(arr) = val.get("models").and_then(Value::as_array)
            {
                for item in arr {
                    let Some(id) = item.get("modelId").and_then(Value::as_str) else {
                        continue;
                    };
                    let parse_num = |k: &str| -> Option<f64> {
                        item.get(k).and_then(|v| {
                            v.as_f64()
                                .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                        })
                    };
                    if let (Some(inp), Some(outp)) = (
                        parse_num("inputCostPerMillion"),
                        parse_num("outputCostPerMillion"),
                    ) {
                        let cr = parse_num("cacheReadCostPerMillion").unwrap_or(inp * 0.1);
                        let cw = parse_num("cacheCreationCostPerMillion").unwrap_or(0.0);
                        rates.insert(
                            id.trim().to_ascii_lowercase(),
                            ModelPricing::new(inp, outp, cr, cw),
                        );
                    }
                }
            }
        }
        Self { rates }
    }

    fn canonicalize_id(raw: &str) -> String {
        let mut s = raw.trim().to_ascii_lowercase();
        if let Some((_, tail)) = s.rsplit_once('/') {
            s = tail.to_string();
        }
        // Strip common effort/thinking suffixes (e.g. gemini-4-neon-xhigh -> gemini-4-neon)
        for suffix in [
            "-ultra",
            "-xhigh",
            "-high",
            "-medium",
            "-low",
            "-minimal",
            "-max",
            "-thinking",
        ] {
            if let Some(stripped) = s.strip_suffix(suffix)
                && !stripped.is_empty()
                // Keep models whose actual name ends in -max (e.g. qwen4-max)
                && !(suffix == "-max" && (stripped.starts_with("qwen")))
            {
                s = stripped.to_string();
                break;
            }
        }
        // Strip trailing 8-digit date stamp (e.g. claude-opus-4-6-20260501)
        if s.len() > 9 {
            let bytes = s.as_bytes();
            let split = s.len() - 9;
            if bytes[split] == b'-' && bytes[split + 1..].iter().all(|b| b.is_ascii_digit()) {
                s.truncate(split);
            }
        }
        s
    }

    fn lookup(&self, model: &str) -> Option<ModelPricing> {
        let raw_lower = model.trim().to_ascii_lowercase();
        if let Some(r) = self.rates.get(&raw_lower) {
            return Some(*r);
        }
        let canon = Self::canonicalize_id(&raw_lower);
        if let Some(r) = self.rates.get(&canon) {
            return Some(*r);
        }
        // Try dot/dash normalization (e.g. claude-opus-5.5 vs claude-opus-5-5)
        let dashed = canon.replace('.', "-");
        if let Some(r) = self.rates.get(&dashed) {
            return Some(*r);
        }
        // Longest prefix match (e.g. gpt-6.2-sol-2026 -> gpt-6.2-sol)
        let mut best: Option<(usize, ModelPricing)> = None;
        for (k, v) in &self.rates {
            if (canon.starts_with(k.as_str()) || dashed.starts_with(k.as_str()))
                && best.is_none_or(|(len, _)| k.len() > len)
            {
                best = Some((k.len(), *v));
            }
        }
        if let Some((_, rate)) = best {
            return Some(rate);
        }
        // Family fallbacks so unknown newer snapshots still produce a sensible estimate
        if canon.contains("claude") {
            if canon.contains("fable") {
                return Some(ModelPricing::new(8.0, 40.0, 0.2, 10.0));
            }
            if canon.contains("opus") {
                return Some(ModelPricing::new(4.0, 20.0, 0.2, 5.0));
            }
            if canon.contains("haiku") {
                return Some(ModelPricing::new(0.8, 4.0, 0.08, 1.0));
            }
            return Some(ModelPricing::new(3.0, 15.0, 0.3, 3.75));
        }
        if canon.contains("gpt") || canon.contains("codex") {
            if canon.contains("astra") {
                return Some(ModelPricing::new(8.0, 40.0, 0.4, 10.0));
            }
            if canon.contains("mini") || canon.contains("nano") || canon.contains("luna") {
                return Some(ModelPricing::new(0.25, 2.0, 0.025, 0.25));
            }
            return Some(ModelPricing::new(2.0, 10.0, 0.1, 2.5));
        }
        if canon.contains("gemini") {
            if canon.contains("flash") {
                return Some(ModelPricing::new(0.5, 3.0, 0.05, 0.0));
            }
            return Some(ModelPricing::new(2.0, 12.0, 0.15, 0.0));
        }
        if canon.contains("deepseek") {
            return Some(ModelPricing::new(0.3, 1.2, 0.02, 0.0));
        }
        None
    }

    fn estimate_entry(&self, entry: &UsageEntry) -> f64 {
        if entry.cost_usd > 0.0 && entry.cost_usd.is_finite() {
            return entry.cost_usd;
        }
        let Some(p) = self.lookup(&entry.model) else {
            return 0.0;
        };
        let uncached_input = if entry.input_includes_cache {
            entry.input_tokens.saturating_sub(entry.cache_read_tokens)
        } else {
            entry.input_tokens
        };
        let usd = (uncached_input as f64 * p.input_per_m
            + entry.cache_read_tokens as f64 * p.cache_read_per_m
            + entry.cache_write_tokens as f64 * p.cache_write_per_m
            + entry.output_tokens as f64 * p.output_per_m)
            / 1_000_000.0;
        if usd.is_finite() && usd > 0.0 {
            usd
        } else {
            0.0
        }
    }
}

fn round_usd(v: f64) -> Option<f64> {
    if v > 0.0 && v.is_finite() {
        Some((v * 10_000.0).round() / 10_000.0)
    } else {
        None
    }
}

#[derive(Debug, Clone, Default)]
struct ModelBucket {
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
    total_tokens: u64,
    cost_usd: f64,
    requests: u64,
}

impl ModelBucket {
    fn add_entry(&mut self, e: &UsageEntry, entry_cost_usd: f64) {
        self.input_tokens = self.input_tokens.saturating_add(e.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(e.output_tokens);
        self.cache_read_tokens = self.cache_read_tokens.saturating_add(e.cache_read_tokens);
        self.cache_write_tokens = self.cache_write_tokens.saturating_add(e.cache_write_tokens);
        self.total_tokens = self.total_tokens.saturating_add(e.total_tokens);
        self.cost_usd += entry_cost_usd;
        self.requests = self.requests.saturating_add(1);
    }
}

#[derive(Debug, Clone)]
struct UsageEntry {
    day: NaiveDate,
    model: String,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
    total_tokens: u64,
    cost_usd: f64,
    /// True if `input_tokens` already includes `cache_read_tokens` (OpenAI Codex schema).
    input_includes_cache: bool,
}

#[derive(Debug, Clone)]
struct ParsedRateLimit {
    ts_ms: i64,
    plan: Option<String>,
    windows: Vec<QuotaWindow>,
}

#[derive(Debug, Clone)]
struct CachedFileData {
    mtime_ns: u128,
    size: u64,
    entries: Vec<UsageEntry>,
    latest_rate_limit: Option<ParsedRateLimit>,
}

/// Passive scan result for a single harness across the last 30 days.
#[derive(Debug, Clone, Default)]
pub struct LocalHarnessStats {
    pub usage: Option<QuotaUsage>,
    pub fallback_plan: Option<String>,
    pub fallback_windows: Vec<QuotaWindow>,
    pub fallback_updated_at: Option<i64>,
}

struct ScannerInner {
    file_cache: HashMap<PathBuf, CachedFileData>,
    snapshot: HashMap<HarnessId, LocalHarnessStats>,
    last_scan_at: Option<Instant>,
}

/// Incremental, cached local session usage scanner for all harnesses.
pub struct UsageScanner {
    roots: UsageScanRoots,
    inner: Mutex<ScannerInner>,
}

impl UsageScanner {
    pub fn new(roots: UsageScanRoots) -> Self {
        Self {
            roots,
            inner: Mutex::new(ScannerInner {
                file_cache: HashMap::new(),
                snapshot: HashMap::new(),
                last_scan_at: None,
            }),
        }
    }

    pub fn default_os() -> Self {
        Self::new(UsageScanRoots::default_os())
    }

    /// Returns the last scanned snapshot without blocking on disk I/O.
    pub fn cached_snapshot(&self) -> HashMap<HarnessId, LocalHarnessStats> {
        self.inner.lock().unwrap().snapshot.clone()
    }

    /// Returns cached stats for one harness without blocking on disk I/O.
    pub fn cached_for(&self, harness: HarnessId) -> Option<LocalHarnessStats> {
        self.inner.lock().unwrap().snapshot.get(&harness).cloned()
    }

    /// Runs an incremental disk scan (safe to call inside `tokio::task::spawn_blocking`).
    /// Skips scanning when `force == false` and the cached snapshot is younger than `SCAN_CACHE_TTL`.
    pub fn scan_blocking(&self, force: bool) -> HashMap<HarnessId, LocalHarnessStats> {
        let today = Local::now().date_naive();
        self.scan_blocking_as_of(today, force)
    }

    pub fn scan_blocking_as_of(
        &self,
        today: NaiveDate,
        force: bool,
    ) -> HashMap<HarnessId, LocalHarnessStats> {
        let mut prev_cache = {
            let guard = self.inner.lock().unwrap();
            if !force
                && let Some(last) = guard.last_scan_at
                && last.elapsed() < SCAN_CACHE_TTL
                && !guard.snapshot.is_empty()
            {
                return guard.snapshot.clone();
            }
            guard.file_cache.clone()
        };

        let cutoff_time = SystemTime::now()
            .checked_sub(Duration::from_secs(
                (MAX_SCAN_AGE_DAYS as u64 + 1).saturating_mul(86_400),
            ))
            .unwrap_or(UNIX_EPOCH);

        let mut next_cache: HashMap<PathBuf, CachedFileData> = HashMap::new();
        let mut out: HashMap<HarnessId, LocalHarnessStats> = HashMap::new();

        let harnesses = [
            HarnessId::Claude,
            HarnessId::Codex,
            HarnessId::Pi,
            HarnessId::Dsh,
            HarnessId::Agy,
            HarnessId::Workbuddy,
        ];

        let pricing = PricingTable::load();
        for harness in harnesses {
            let files = collect_candidate_files(&self.roots, harness, cutoff_time);
            if files.is_empty() {
                continue;
            }
            let stats = aggregate_harness_files(
                harness,
                &files,
                today,
                &pricing,
                &mut prev_cache,
                &mut next_cache,
            );
            if stats.usage.is_some() || !stats.fallback_windows.is_empty() {
                out.insert(harness, stats);
            }
        }

        let mut guard = self.inner.lock().unwrap();
        guard.file_cache = next_cache;
        guard.snapshot = out.clone();
        guard.last_scan_at = Some(Instant::now());
        out
    }
}

fn collect_candidate_files(
    roots: &UsageScanRoots,
    harness: HarnessId,
    cutoff: SystemTime,
) -> Vec<(PathBuf, u128, u64)> {
    let mut found: Vec<(PathBuf, u128, u64)> = Vec::new();
    match harness {
        HarnessId::Claude => {
            if let Some(ref dir) = roots.claude_projects {
                walk_matching(dir, 3, cutoff, &mut found, |p| {
                    p.extension().is_some_and(|e| e == "jsonl")
                });
            }
        }
        HarnessId::Codex => {
            if let Some(ref home) = roots.codex_home {
                walk_matching(&home.join("sessions"), 5, cutoff, &mut found, |p| {
                    p.extension().is_some_and(|e| e == "jsonl")
                });
                walk_matching(
                    &home.join("archived_sessions"),
                    2,
                    cutoff,
                    &mut found,
                    |p| p.extension().is_some_and(|e| e == "jsonl"),
                );
            }
        }
        HarnessId::Pi => {
            if let Some(ref home) = roots.pi_home {
                walk_matching(
                    &home.join("agent").join("sessions"),
                    4,
                    cutoff,
                    &mut found,
                    |p| p.extension().is_some_and(|e| e == "jsonl"),
                );
                if found.is_empty() {
                    walk_matching(&home.join("sessions"), 4, cutoff, &mut found, |p| {
                        p.extension().is_some_and(|e| e == "jsonl")
                    });
                }
            }
        }
        HarnessId::Dsh => {
            if let Some(ref dir) = roots.dsh_sessions {
                walk_matching(dir, 3, cutoff, &mut found, |p| {
                    let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
                        return false;
                    };
                    matches!(
                        name,
                        "session.jsonl.zstd"
                            | "session.jsonl.zst"
                            | "session.jsonl"
                            | "session.v4.jsonl.zstd"
                            | "session.v4.jsonl.zst"
                            | "session.v4.jsonl"
                    )
                });
            }
        }
        HarnessId::Workbuddy => {
            if let Some(ref dir) = roots.workbuddy_projects {
                walk_matching(dir, 2, cutoff, &mut found, |p| {
                    p.extension().is_some_and(|e| e == "jsonl")
                });
            }
        }
        HarnessId::Agy => {
            if let Some(ref brain) = roots.agy_brain
                && let Ok(entries) = fs::read_dir(brain)
            {
                for ent in entries.flatten() {
                    let p = ent
                        .path()
                        .join(".system_generated")
                        .join("logs")
                        .join("transcript.jsonl");
                    if let Ok(meta) = fs::metadata(&p)
                        && meta.is_file()
                        && let Ok(mtime) = meta.modified()
                        && mtime >= cutoff
                    {
                        let mtime_ns = mtime
                            .duration_since(UNIX_EPOCH)
                            .map(|d| d.as_nanos())
                            .unwrap_or(0);
                        found.push((p, mtime_ns, meta.len()));
                    }
                }
            }
        }
        HarnessId::Echo => {}
    }

    // Keep most recently modified files first and cap for bounded scan latency.
    found.sort_by_key(|a| std::cmp::Reverse(a.1));
    found.truncate(MAX_FILES_PER_HARNESS);
    found
}

fn walk_matching<F>(
    dir: &Path,
    max_depth: usize,
    cutoff: SystemTime,
    out: &mut Vec<(PathBuf, u128, u64)>,
    matcher: F,
) where
    F: Fn(&Path) -> bool + Copy,
{
    if max_depth == 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for ent in entries.flatten() {
        let path = ent.path();
        let Ok(ft) = ent.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            walk_matching(&path, max_depth - 1, cutoff, out, matcher);
        } else if ft.is_file()
            && matcher(&path)
            && let Ok(meta) = ent.metadata()
            && let Ok(mtime) = meta.modified()
            && mtime >= cutoff
        {
            let mtime_ns = mtime
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            out.push((path, mtime_ns, meta.len()));
        }
    }
}

fn aggregate_harness_files(
    harness: HarnessId,
    files: &[(PathBuf, u128, u64)],
    today: NaiveDate,
    pricing: &PricingTable,
    prev_cache: &mut HashMap<PathBuf, CachedFileData>,
    next_cache: &mut HashMap<PathBuf, CachedFileData>,
) -> LocalHarnessStats {
    let day_7_cutoff = today - ChronoDuration::days(6);
    let day_30_cutoff = today - ChronoDuration::days(29);

    let mut daily_7: [u64; 7] = [0; 7];
    let mut tokens_today: u64 = 0;
    let mut cost_today: f64 = 0.0;
    let mut cost_7d: f64 = 0.0;
    let mut cost_30d: f64 = 0.0;
    let mut tokens_7d: u64 = 0;
    let mut tokens_30d: u64 = 0;
    let mut requests_7d: u64 = 0;
    let mut sessions_7d: u64 = 0;
    let mut cache_num: u64 = 0;
    let mut cache_den: u64 = 0;
    let mut models_30d: HashMap<String, ModelBucket> = HashMap::new();
    let mut best_rl: Option<ParsedRateLimit> = None;

    for (path, mtime_ns, size) in files {
        let data = match prev_cache.remove(path) {
            Some(cached) if cached.mtime_ns == *mtime_ns && cached.size == *size => cached,
            _ => parse_file_for_harness(harness, path, *mtime_ns, *size),
        };

        if let Some(ref rl) = data.latest_rate_limit
            && best_rl.as_ref().is_none_or(|cur| rl.ts_ms > cur.ts_ms)
        {
            best_rl = Some(rl.clone());
        }

        let mut file_has_7d_activity = false;
        for entry in &data.entries {
            if entry.day < day_30_cutoff || entry.day > today {
                continue;
            }
            let entry_cost = pricing.estimate_entry(entry);
            tokens_30d = tokens_30d.saturating_add(entry.total_tokens);
            cost_30d += entry_cost;
            let bucket = models_30d.entry(entry.model.clone()).or_default();
            bucket.add_entry(entry, entry_cost);

            if entry.day >= day_7_cutoff {
                file_has_7d_activity = true;
                let offset = (entry.day - day_7_cutoff).num_days();
                if (0..7).contains(&offset) {
                    daily_7[offset as usize] =
                        daily_7[offset as usize].saturating_add(entry.total_tokens);
                }
                tokens_7d = tokens_7d.saturating_add(entry.total_tokens);
                cost_7d += entry_cost;
                requests_7d = requests_7d.saturating_add(1);

                cache_num = cache_num.saturating_add(entry.cache_read_tokens);
                let prompt_total = if entry.input_includes_cache {
                    entry.input_tokens.max(entry.cache_read_tokens)
                } else {
                    entry
                        .input_tokens
                        .saturating_add(entry.cache_read_tokens)
                        .saturating_add(entry.cache_write_tokens)
                };
                cache_den = cache_den.saturating_add(prompt_total);
            }

            if entry.day == today {
                tokens_today = tokens_today.saturating_add(entry.total_tokens);
                cost_today += entry_cost;
            }
        }

        if file_has_7d_activity {
            sessions_7d = sessions_7d.saturating_add(1);
        }

        next_cache.insert(path.clone(), data);
    }

    let mut stats = LocalHarnessStats::default();
    if let Some(rl) = best_rl {
        stats.fallback_plan = rl.plan;
        stats.fallback_windows = rl.windows;
        stats.fallback_updated_at = Some(rl.ts_ms);
    }

    if models_30d.is_empty() && tokens_30d == 0 {
        return stats;
    }

    let total_requests_30d: u64 = models_30d.values().map(|b| b.requests).sum();
    let mut models_vec: Vec<QuotaModelUsage> = models_30d
        .into_iter()
        .map(|(model, b)| {
            let share = if tokens_30d > 0 {
                Some(((b.total_tokens as f64 / tokens_30d as f64) * 1000.0).round() / 10.0)
            } else if total_requests_30d > 0 {
                Some(((b.requests as f64 / total_requests_30d as f64) * 1000.0).round() / 10.0)
            } else {
                None
            };
            QuotaModelUsage {
                model,
                tokens: b.total_tokens,
                input_tokens: (b.input_tokens > 0).then_some(b.input_tokens),
                output_tokens: (b.output_tokens > 0).then_some(b.output_tokens),
                cache_read_tokens: (b.cache_read_tokens > 0).then_some(b.cache_read_tokens),
                cache_write_tokens: (b.cache_write_tokens > 0).then_some(b.cache_write_tokens),
                cost_usd: round_usd(b.cost_usd),
                requests: b.requests,
                share_percent: share,
            }
        })
        .collect();

    models_vec.sort_by(|a, b| {
        b.tokens
            .cmp(&a.tokens)
            .then_with(|| b.requests.cmp(&a.requests))
            .then_with(|| a.model.cmp(&b.model))
    });
    models_vec.truncate(MAX_MODELS_RETURNED);

    let cache_hit_percent = if cache_den > 0 {
        Some(((cache_num as f64 / cache_den as f64) * 1000.0).round() / 10.0)
    } else {
        None
    };

    let any_cost = cost_today > 0.0 || cost_7d > 0.0 || cost_30d > 0.0;
    stats.usage = Some(QuotaUsage {
        tokens_today,
        cost_today: round_usd(cost_today),
        cost_7d: round_usd(cost_7d),
        cost_30d: round_usd(cost_30d),
        currency: if any_cost {
            Some("USD".to_string())
        } else {
            None
        },
        daily: daily_7.to_vec(),
        tokens_7d: Some(tokens_7d),
        tokens_30d: Some(tokens_30d),
        cache_hit_percent,
        requests_7d: Some(requests_7d),
        sessions_7d: Some(sessions_7d),
        models: if models_vec.is_empty() {
            None
        } else {
            Some(models_vec)
        },
    });
    stats
}

fn parse_file_for_harness(
    harness: HarnessId,
    path: &Path,
    mtime_ns: u128,
    size: u64,
) -> CachedFileData {
    let fallback_day = date_from_ns(mtime_ns);
    let mut data = CachedFileData {
        mtime_ns,
        size,
        entries: Vec::new(),
        latest_rate_limit: None,
    };

    let Ok(file) = File::open(path) else {
        return data;
    };

    let is_zstd = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("zstd") || e.eq_ignore_ascii_case("zst"));

    if is_zstd {
        let Ok(dec) = zstd::stream::read::Decoder::new(file) else {
            return data;
        };
        let mut reader = BufReader::new(dec);
        parse_lines_for_harness(harness, &mut reader, fallback_day, &mut data);
    } else {
        let mut reader = BufReader::new(file);
        parse_lines_for_harness(harness, &mut reader, fallback_day, &mut data);
    }

    data
}

fn parse_lines_for_harness<R: BufRead>(
    harness: HarnessId,
    reader: &mut R,
    fallback_day: NaiveDate,
    out: &mut CachedFileData,
) {
    match harness {
        HarnessId::Claude => parse_claude_lines(reader, fallback_day, out),
        HarnessId::Codex => parse_codex_lines(reader, fallback_day, out),
        HarnessId::Pi => parse_pi_lines(reader, fallback_day, out),
        HarnessId::Dsh => parse_dsh_lines(reader, fallback_day, out),
        HarnessId::Agy => parse_agy_lines(reader, fallback_day, out),
        HarnessId::Workbuddy => parse_workbuddy_lines(reader, fallback_day, out),
        HarnessId::Echo => {}
    }
}

fn read_bounded_line<R: BufRead>(reader: &mut R, buf: &mut String) -> Option<bool> {
    buf.clear();
    match reader.read_line(buf) {
        Ok(0) => None,
        Ok(n) if n > MAX_LINE_BYTES => Some(false),
        Ok(_) => Some(true),
        Err(_) => None,
    }
}

fn normalize_model_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed == "<synthetic>"
        || trimmed.eq_ignore_ascii_case("unknown")
        || trimmed.eq_ignore_ascii_case("none")
    {
        return None;
    }
    if trimmed.starts_with('[')
        && trimmed.ends_with(']')
        && let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed)
        && let Some(m) = arr.get(1).and_then(|v| v.as_str())
    {
        return normalize_model_name(m);
    }
    Some(trimmed.to_string())
}

fn parse_day_from_value(val: Option<&Value>, fallback: NaiveDate) -> NaiveDate {
    let Some(v) = val else {
        return fallback;
    };
    if let Some(s) = v.as_str() {
        if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
            return dt.with_timezone(&Local).date_naive();
        }
        if s.len() >= 10
            && let Ok(d) = NaiveDate::parse_from_str(&s[..10], "%Y-%m-%d")
        {
            return d;
        }
    } else if let Some(n) = v.as_i64() {
        let secs = if n > 1_000_000_000_000 { n / 1000 } else { n };
        if let Some(dt) = Utc.timestamp_opt(secs, 0).single() {
            return dt.with_timezone(&Local).date_naive();
        }
    }
    fallback
}

fn parse_ts_ms(val: Option<&Value>) -> Option<i64> {
    let v = val?;
    if let Some(s) = v.as_str() {
        DateTime::parse_from_rfc3339(s)
            .ok()
            .map(|dt| dt.timestamp_millis())
    } else {
        v.as_i64()
            .map(|n| if n > 1_000_000_000_000 { n } else { n * 1000 })
    }
}

fn date_from_ns(mtime_ns: u128) -> NaiveDate {
    let secs = (mtime_ns / 1_000_000_000) as i64;
    Utc.timestamp_opt(secs, 0)
        .single()
        .map(|dt| dt.with_timezone(&Local).date_naive())
        .unwrap_or_else(|| Local::now().date_naive())
}

fn u64_field(obj: &Value, key: &str) -> u64 {
    obj.get(key).and_then(|v| v.as_u64()).unwrap_or(0)
}

fn f64_field(obj: &Value, key: &str) -> f64 {
    obj.get(key).and_then(|v| v.as_f64()).unwrap_or(0.0)
}

/// Claude Code (`~/.claude/projects/*/*.jsonl`):
/// Deduplicates streaming assistant chunks by `message.id` (taking the max token counts).
fn parse_claude_lines<R: BufRead>(
    reader: &mut R,
    fallback_day: NaiveDate,
    out: &mut CachedFileData,
) {
    let mut line = String::new();
    let mut by_msg_id: HashMap<String, UsageEntry> = HashMap::new();
    let mut anonymous: Vec<UsageEntry> = Vec::new();

    while let Some(ok) = read_bounded_line(reader, &mut line) {
        if !ok || !line.contains("\"assistant\"") || !line.contains("\"usage\"") {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if obj.get("type").and_then(|v| v.as_str()) != Some("assistant") {
            continue;
        }
        let Some(msg) = obj.get("message") else {
            continue;
        };
        let Some(usage) = msg.get("usage") else {
            continue;
        };
        let Some(model) = msg
            .get("model")
            .and_then(|v| v.as_str())
            .and_then(normalize_model_name)
        else {
            continue;
        };

        let input_tokens = u64_field(usage, "input_tokens");
        let output_tokens = u64_field(usage, "output_tokens");
        let cache_read_tokens = u64_field(usage, "cache_read_input_tokens");
        let cache_write_tokens = u64_field(usage, "cache_creation_input_tokens");
        let total_tokens = input_tokens
            .saturating_add(output_tokens)
            .saturating_add(cache_read_tokens)
            .saturating_add(cache_write_tokens);
        if total_tokens == 0 {
            continue;
        }

        let day = parse_day_from_value(obj.get("timestamp"), fallback_day);
        let entry = UsageEntry {
            day,
            model,
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens,
            total_tokens,
            cost_usd: f64_field(&obj, "costUSD"),
            input_includes_cache: false,
        };

        if let Some(msg_id) = msg
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            match by_msg_id.get_mut(msg_id) {
                Some(prev) => {
                    if entry.total_tokens >= prev.total_tokens {
                        *prev = entry;
                    }
                }
                None => {
                    by_msg_id.insert(msg_id.to_string(), entry);
                }
            }
        } else {
            anonymous.push(entry);
        }
    }

    out.entries.extend(by_msg_id.into_values());
    out.entries.extend(anonymous);
}

/// WorkBuddy (`~/.workbuddy/projects/<slug>/<id>.jsonl`): `providerData.rawUsage` of assistant
/// messages, one entry per `messageId`. `prompt_tokens` contains the cached part.
fn parse_workbuddy_lines<R: BufRead>(
    reader: &mut R,
    fallback_day: NaiveDate,
    out: &mut CachedFileData,
) {
    let mut line = String::new();
    let mut seen: HashSet<String> = HashSet::new();
    while let Some(ok) = read_bounded_line(reader, &mut line) {
        if !ok || !line.contains("\"rawUsage\"") {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let Some(data) = obj.get("providerData") else {
            continue;
        };
        let Some(usage) = data.get("rawUsage") else {
            continue;
        };
        let Some(model) = ["requestModelId", "model"]
            .iter()
            .find_map(|k| data.get(*k).and_then(Value::as_str))
            .and_then(normalize_model_name)
        else {
            continue;
        };
        let input_tokens = u64_field(usage, "prompt_tokens");
        let output_tokens = u64_field(usage, "completion_tokens");
        let total_tokens = input_tokens.saturating_add(output_tokens);
        if total_tokens == 0 {
            continue;
        }
        if let Some(id) = data.get("messageId").and_then(Value::as_str)
            && !seen.insert(id.to_string())
        {
            continue;
        }
        out.entries.push(UsageEntry {
            day: parse_day_from_value(obj.get("timestamp"), fallback_day),
            model,
            input_tokens,
            output_tokens,
            cache_read_tokens: u64_field(usage, "prompt_cache_hit_tokens")
                .max(u64_field(usage, "cache_read_input_tokens")),
            cache_write_tokens: 0,
            total_tokens,
            cost_usd: 0.0,
            input_includes_cache: true,
        });
    }
}

/// Codex (`~/.codex/sessions/**/*.jsonl` & `archived_sessions/*.jsonl`):
/// Tracks current model via `turn_context` / `session_meta`, reads `token_usage_record`
/// (deduplicated by `response_id`), falls back to `event_msg.token_count`, and passively
/// captures the latest `rate_limits` window snapshot.
fn parse_codex_lines<R: BufRead>(
    reader: &mut R,
    fallback_day: NaiveDate,
    out: &mut CachedFileData,
) {
    let mut line = String::new();
    let mut current_model: Option<String> = None;
    let mut seen_response_ids: HashSet<String> = HashSet::new();
    let mut saw_token_usage_record = false;
    let mut fallback_entries: Vec<UsageEntry> = Vec::new();
    let mut prev_total_tokens: u64 = 0;

    while let Some(ok) = read_bounded_line(reader, &mut line) {
        if !ok {
            continue;
        }
        let interesting = line.contains("\"turn_context\"")
            || line.contains("\"session_meta\"")
            || line.contains("\"token_usage_record\"")
            || line.contains("\"token_count\"");
        if !interesting {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let kind = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let payload = obj.get("payload");

        match kind {
            "session_meta" => {
                if let Some(pl) = payload
                    && let Some(m) = pl
                        .get("model")
                        .and_then(|v| v.as_str())
                        .or_else(|| {
                            pl.pointer("/base_instructions/provenance/model")
                                .and_then(|v| v.as_str())
                        })
                        .and_then(normalize_model_name)
                {
                    current_model = Some(m);
                }
            }
            "turn_context" => {
                if let Some(pl) = payload
                    && let Some(m) = pl
                        .get("model")
                        .and_then(|v| v.as_str())
                        .and_then(normalize_model_name)
                {
                    current_model = Some(m);
                }
            }
            "token_usage_record" => {
                let Some(pl) = payload else { continue };
                let Some(usage) = pl.get("usage") else {
                    continue;
                };
                if let Some(rid) = pl
                    .get("response_id")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    && !seen_response_ids.insert(rid.to_string())
                {
                    continue;
                }
                saw_token_usage_record = true;
                let input_tokens = u64_field(usage, "input_tokens");
                let cached_input_tokens = u64_field(usage, "cached_input_tokens");
                let cache_write_tokens = u64_field(usage, "cache_write_input_tokens");
                let output_tokens = u64_field(usage, "output_tokens");
                let total_tokens = u64_field(usage, "total_tokens")
                    .max(input_tokens.saturating_add(output_tokens));
                if total_tokens == 0 {
                    continue;
                }
                let model = pl
                    .get("model")
                    .and_then(|v| v.as_str())
                    .and_then(normalize_model_name)
                    .or_else(|| current_model.clone())
                    .unwrap_or_else(|| "codex".to_string());
                let day = parse_day_from_value(obj.get("timestamp"), fallback_day);
                out.entries.push(UsageEntry {
                    day,
                    model,
                    input_tokens,
                    output_tokens,
                    cache_read_tokens: cached_input_tokens,
                    cache_write_tokens,
                    total_tokens,
                    cost_usd: 0.0,
                    input_includes_cache: true,
                });
            }
            "event_msg" => {
                let Some(pl) = payload else { continue };
                if pl.get("type").and_then(|v| v.as_str()) != Some("token_count") {
                    continue;
                }
                if let Some(rl) = pl.get("rate_limits")
                    && let Some(parsed) = parse_codex_log_rate_limits(rl, obj.get("timestamp"))
                {
                    out.latest_rate_limit = Some(parsed);
                }
                if saw_token_usage_record {
                    continue;
                }
                let Some(info) = pl.get("info") else {
                    continue;
                };
                let total_u = info.get("total_token_usage");
                let cur_total = total_u.map(|u| u64_field(u, "total_tokens")).unwrap_or(0);
                if cur_total > 0 && cur_total == prev_total_tokens {
                    continue;
                }
                prev_total_tokens = cur_total;
                let Some(last_u) = info.get("last_token_usage") else {
                    continue;
                };
                let input_tokens = u64_field(last_u, "input_tokens");
                let cached_input_tokens = u64_field(last_u, "cached_input_tokens");
                let cache_write_tokens = u64_field(last_u, "cache_write_input_tokens");
                let output_tokens = u64_field(last_u, "output_tokens");
                let total_tokens = u64_field(last_u, "total_tokens")
                    .max(input_tokens.saturating_add(output_tokens));
                if total_tokens == 0 {
                    continue;
                }
                let model = current_model.clone().unwrap_or_else(|| "codex".to_string());
                let day = parse_day_from_value(obj.get("timestamp"), fallback_day);
                fallback_entries.push(UsageEntry {
                    day,
                    model,
                    input_tokens,
                    output_tokens,
                    cache_read_tokens: cached_input_tokens,
                    cache_write_tokens,
                    total_tokens,
                    cost_usd: 0.0,
                    input_includes_cache: true,
                });
            }
            _ => {}
        }
    }

    if !saw_token_usage_record {
        out.entries.extend(fallback_entries);
    }
}

fn parse_codex_log_rate_limits(rl: &Value, ts_val: Option<&Value>) -> Option<ParsedRateLimit> {
    let mut windows = Vec::new();
    for key in ["primary", "secondary"] {
        if let Some(w) = rl.get(key).filter(|v| v.is_object()) {
            let Some(used_percent) = w.get("used_percent").and_then(|v| v.as_f64()) else {
                continue;
            };
            let mins = w
                .get("window_minutes")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let kind = match mins {
                240..=360 => QuotaWindowKind::FiveHours,
                9000..=11000 => QuotaWindowKind::Week,
                40000..=46000 => QuotaWindowKind::Month,
                _ => QuotaWindowKind::Other,
            };
            let resets_at = w
                .get("resets_at")
                .and_then(|v| v.as_i64())
                .map(|t| if t < 1_000_000_000_000 { t * 1000 } else { t });
            windows.push(QuotaWindow {
                kind,
                label: None,
                used_percent: used_percent.clamp(0.0, 100.0),
                resets_at,
            });
        }
    }
    if windows.is_empty() {
        return None;
    }
    let plan = rl
        .get("plan_type")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let ts_ms = parse_ts_ms(ts_val).unwrap_or_else(|| Utc::now().timestamp_millis());
    Some(ParsedRateLimit {
        ts_ms,
        plan,
        windows,
    })
}

/// pi (`~/.pi/agent/sessions/**/*.jsonl`):
/// Tracks `model_change` and reads `type == "message"` with `message.role == "assistant"`.
fn parse_pi_lines<R: BufRead>(reader: &mut R, fallback_day: NaiveDate, out: &mut CachedFileData) {
    let mut line = String::new();
    let mut current_model: Option<String> = None;
    let mut seen_ids: HashSet<String> = HashSet::new();

    while let Some(ok) = read_bounded_line(reader, &mut line) {
        if !ok {
            continue;
        }
        if !line.contains("\"model_change\"") && !line.contains("\"assistant\"") {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let kind = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if kind == "model_change" {
            if let Some(m) = obj
                .get("modelId")
                .and_then(|v| v.as_str())
                .and_then(normalize_model_name)
            {
                current_model = Some(m);
            }
            continue;
        }
        if kind != "message" {
            continue;
        }
        let Some(msg) = obj.get("message") else {
            continue;
        };
        if msg.get("role").and_then(|v| v.as_str()) != Some("assistant") {
            continue;
        }
        if let Some(rid) = msg
            .get("responseId")
            .and_then(|v| v.as_str())
            .or_else(|| obj.get("id").and_then(|v| v.as_str()))
            .filter(|s| !s.is_empty())
            && !seen_ids.insert(rid.to_string())
        {
            continue;
        }
        let Some(usage) = msg.get("usage") else {
            continue;
        };
        let input_tokens = u64_field(usage, "input");
        let output_tokens = u64_field(usage, "output");
        let cache_read_tokens = u64_field(usage, "cacheRead");
        let cache_write_tokens = u64_field(usage, "cacheWrite");
        let total_tokens = u64_field(usage, "totalTokens").max(
            input_tokens
                .saturating_add(output_tokens)
                .saturating_add(cache_read_tokens)
                .saturating_add(cache_write_tokens),
        );
        let cost_usd = usage
            .pointer("/cost/total")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let model = msg
            .get("model")
            .and_then(|v| v.as_str())
            .and_then(normalize_model_name)
            .or_else(|| current_model.clone())
            .unwrap_or_else(|| "pi".to_string());
        let day = parse_day_from_value(
            obj.get("timestamp").or_else(|| msg.get("timestamp")),
            fallback_day,
        );
        out.entries.push(UsageEntry {
            day,
            model,
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens,
            total_tokens,
            cost_usd,
            input_includes_cache: false,
        });
    }
}

/// DSH (`~/.dsh/sessions/*/session.jsonl[.zstd]`):
/// Tracks `request/header` (`data.header.config.model`) and `assistant/message` (`data.message.source.model`).
fn parse_dsh_lines<R: BufRead>(reader: &mut R, fallback_day: NaiveDate, out: &mut CachedFileData) {
    let mut line = String::new();
    let mut current_model: Option<String> = None;

    while let Some(ok) = read_bounded_line(reader, &mut line) {
        if !ok {
            continue;
        }
        if !line.contains("request/header") && !line.contains("assistant/message") {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let kind = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if kind == "request/header" {
            if let Some(m) = obj
                .pointer("/data/header/config/model")
                .and_then(|v| v.as_str())
                .and_then(normalize_model_name)
            {
                current_model = Some(m);
            }
            continue;
        }
        if kind != "assistant/message" {
            continue;
        }
        let msg = obj.pointer("/data/message");
        let model = msg
            .and_then(|m| m.pointer("/source/model"))
            .and_then(|v| v.as_str())
            .and_then(normalize_model_name)
            .or_else(|| current_model.clone());
        let Some(model) = model else { continue };

        let usage = msg
            .and_then(|m| m.get("usage"))
            .or_else(|| obj.pointer("/data/usage"));
        let (input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, total_tokens) =
            if let Some(u) = usage {
                let inp = u64_field(u, "input_tokens").max(u64_field(u, "inputTokens"));
                let outp = u64_field(u, "output_tokens").max(u64_field(u, "outputTokens"));
                let cr =
                    u64_field(u, "cache_read_input_tokens").max(u64_field(u, "cacheReadTokens"));
                let cw = u64_field(u, "cache_creation_input_tokens")
                    .max(u64_field(u, "cacheWriteTokens"));
                let tot = u64_field(u, "total_tokens")
                    .max(u64_field(u, "totalTokens"))
                    .max(
                        inp.saturating_add(outp)
                            .saturating_add(cr)
                            .saturating_add(cw),
                    );
                (inp, outp, cr, cw, tot)
            } else {
                (0, 0, 0, 0, 0)
            };

        let day = parse_day_from_value(obj.get("time"), fallback_day);
        out.entries.push(UsageEntry {
            day,
            model,
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens,
            total_tokens,
            cost_usd: 0.0,
            input_includes_cache: false,
        });
    }
}

/// Antigravity (`~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl`):
/// Reads `PLANNER_RESPONSE` entries with `model`, `input_tokens`, `cache_read_tokens`, `output_tokens`.
fn parse_agy_lines<R: BufRead>(reader: &mut R, fallback_day: NaiveDate, out: &mut CachedFileData) {
    let mut line = String::new();
    while let Some(ok) = read_bounded_line(reader, &mut line) {
        if !ok || !line.contains("\"PLANNER_RESPONSE\"") {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if obj.get("type").and_then(|v| v.as_str()) != Some("PLANNER_RESPONSE") {
            continue;
        }
        let Some(model) = obj
            .get("model")
            .and_then(|v| v.as_str())
            .and_then(normalize_model_name)
        else {
            continue;
        };
        let input_tokens = u64_field(&obj, "input_tokens");
        let cache_read_tokens = u64_field(&obj, "cache_read_tokens");
        let output_tokens = u64_field(&obj, "output_tokens");
        let total_tokens = input_tokens
            .saturating_add(output_tokens)
            .saturating_add(cache_read_tokens);
        let day = parse_day_from_value(
            obj.get("created_at").or_else(|| obj.get("timestamp")),
            fallback_day,
        );
        out.entries.push(UsageEntry {
            day,
            model,
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens: 0,
            total_tokens,
            cost_usd: 0.0,
            input_includes_cache: false,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!("rd-hub-usage-test-{}", ulid::Ulid::new()));
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_file(path: &Path, content: &str) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    #[test]
    fn scans_all_harnesses_with_dedup_and_model_shares() {
        let tmp = TestDir::new();
        let today = Local::now().date_naive();
        let today_iso = format!("{today}T10:15:00Z");
        let yesterday = today - ChronoDuration::days(1);
        let yesterday_iso = format!("{yesterday}T09:00:00Z");

        // 1. Claude: two streaming updates for same message.id should deduplicate to final max
        let claude_dir = tmp.path().join("claude_projects");
        write_file(
            &claude_dir.join("proj-a/sess1.jsonl"),
            &format!(
                concat!(
                    "{{\"type\":\"assistant\",\"timestamp\":\"{t}\",\"message\":{{\"id\":\"m1\",\"model\":\"claude-opus-4-6\",\"usage\":{{\"input_tokens\":100,\"output_tokens\":20,\"cache_read_input_tokens\":800,\"cache_creation_input_tokens\":100}}}}}}\n",
                    "{{\"type\":\"assistant\",\"timestamp\":\"{t}\",\"message\":{{\"id\":\"m1\",\"model\":\"claude-opus-4-6\",\"usage\":{{\"input_tokens\":100,\"output_tokens\":200,\"cache_read_input_tokens\":800,\"cache_creation_input_tokens\":100}}}}}}\n",
                    "{{\"type\":\"assistant\",\"timestamp\":\"{y}\",\"message\":{{\"id\":\"m2\",\"model\":\"claude-sonnet-4-6\",\"usage\":{{\"input_tokens\":300,\"output_tokens\":100,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0}}}}}}\n"
                ),
                t = today_iso,
                y = yesterday_iso
            ),
        );

        // 2. Codex: turn_context + token_usage_record (with dup response_id) + rate_limits
        let codex_home = tmp.path().join("codex_home");
        write_file(
            &codex_home.join("sessions/2026/12/01/rollout-1.jsonl"),
            &format!(
                concat!(
                    "{{\"type\":\"turn_context\",\"timestamp\":\"{t}\",\"payload\":{{\"model\":\"gpt-6.2-sol\"}}}}\n",
                    "{{\"type\":\"token_usage_record\",\"timestamp\":\"{t}\",\"payload\":{{\"response_id\":\"r1\",\"usage\":{{\"input_tokens\":1000,\"cached_input_tokens\":600,\"output_tokens\":250,\"total_tokens\":1250}}}}}}\n",
                    "{{\"type\":\"token_usage_record\",\"timestamp\":\"{t}\",\"payload\":{{\"response_id\":\"r1\",\"usage\":{{\"input_tokens\":1000,\"cached_input_tokens\":600,\"output_tokens\":250,\"total_tokens\":1250}}}}}}\n",
                    "{{\"type\":\"event_msg\",\"timestamp\":\"{t}\",\"payload\":{{\"type\":\"token_count\",\"rate_limits\":{{\"primary\":{{\"used_percent\":42.0,\"window_minutes\":300,\"resets_at\":1796000000}},\"plan_type\":\"pro\"}}}}}}\n"
                ),
                t = today_iso
            ),
        );

        // 3. pi
        let pi_home = tmp.path().join("pi_home");
        write_file(
            &pi_home.join("agent/sessions/s1.jsonl"),
            &format!(
                "{{\"type\":\"message\",\"id\":\"p1\",\"timestamp\":\"{t}\",\"message\":{{\"role\":\"assistant\",\"model\":\"gpt-6-luna\",\"responseId\":\"pr1\",\"usage\":{{\"input\":400,\"output\":100,\"cacheRead\":0,\"cacheWrite\":0,\"totalTokens\":500,\"cost\":{{\"total\":0.02}}}}}}}}\n",
                t = today_iso
            ),
        );

        // 4. DSH zstd log
        let dsh_dir = tmp.path().join("dsh_sessions");
        let dsh_path = dsh_dir.join("abc/session.jsonl.zstd");
        fs::create_dir_all(dsh_path.parent().unwrap()).unwrap();
        let dsh_now_ms = Utc::now().timestamp_millis();
        let dsh_raw = format!(
            "{{\"type\":\"request/header\",\"time\":{ms},\"data\":{{\"header\":{{\"config\":{{\"model\":\"deepseek-v4-flash\"}}}}}}}}\n\
             {{\"type\":\"assistant/message\",\"time\":{ms},\"data\":{{\"message\":{{\"source\":{{\"model\":\"deepseek-v4-flash\"}}}}}}}}\n",
            ms = dsh_now_ms
        );
        {
            let f = File::create(&dsh_path).unwrap();
            let mut enc = zstd::stream::write::Encoder::new(f, 1).unwrap();
            enc.write_all(dsh_raw.as_bytes()).unwrap();
            enc.finish().unwrap();
        }

        // 5. Antigravity transcript
        let agy_brain = tmp.path().join("agy_brain");
        write_file(
            &agy_brain.join("conv-1/.system_generated/logs/transcript.jsonl"),
            &format!(
                "{{\"type\":\"PLANNER_RESPONSE\",\"created_at\":\"{t}\",\"model\":\"gemini-4-neon-xhigh\",\"input_tokens\":900,\"cache_read_tokens\":300,\"output_tokens\":200}}\n",
                t = today_iso
            ),
        );

        // 6. WorkBuddy: the same model call written twice counts once
        let workbuddy_dir = tmp.path().join("workbuddy_projects");
        let wb_line = serde_json::json!({"type":"message","role":"assistant","timestamp":Utc::now().timestamp_millis(),
            "providerData":{"messageId":"w1","requestModelId":"kimi-k3","rawUsage":{
                "prompt_tokens":1000,"completion_tokens":100,"prompt_cache_hit_tokens":600}}});
        write_file(
            &workbuddy_dir.join("Users-x-demo/s1.jsonl"),
            &format!("{wb_line}\n{wb_line}\n"),
        );

        let scanner = UsageScanner::new(UsageScanRoots {
            claude_projects: Some(claude_dir),
            codex_home: Some(codex_home),
            pi_home: Some(pi_home),
            dsh_sessions: Some(dsh_dir),
            agy_brain: Some(agy_brain),
            workbuddy_projects: Some(workbuddy_dir),
        });

        let snap = scanner.scan_blocking_as_of(today, true);

        // Claude assertions (100+200+800+100 = 1200 today, 400 yesterday => 1600 total)
        let claude = snap
            .get(&HarnessId::Claude)
            .unwrap()
            .usage
            .as_ref()
            .unwrap();
        assert_eq!(claude.tokens_today, 1200);
        assert_eq!(claude.tokens_7d, Some(1600));
        assert_eq!(claude.requests_7d, Some(2));
        let claude_models = claude.models.as_ref().unwrap();
        assert_eq!(claude_models.len(), 2);
        assert_eq!(claude_models[0].model, "claude-opus-4-6");
        assert_eq!(claude_models[0].tokens, 1200);
        assert_eq!(claude_models[0].share_percent, Some(75.0));
        assert!(claude.cost_today.unwrap_or(0.0) > 0.0);
        assert!(claude.cost_7d.unwrap_or(0.0) > claude.cost_today.unwrap_or(0.0));
        assert!(claude_models[0].cost_usd.unwrap_or(0.0) > 0.0);

        // Codex assertions (deduplicated r1 = 1250, cache 60%, passive rate limit 42%)
        // Equivalent API cost uses uncached_input = 1000 - 600 = 400 (no double-charge on cache read)
        let codex_stats = snap.get(&HarnessId::Codex).unwrap();
        let codex = codex_stats.usage.as_ref().unwrap();
        assert_eq!(codex.tokens_today, 1250);
        assert_eq!(codex.cache_hit_percent, Some(60.0));
        assert_eq!(codex.models.as_ref().unwrap()[0].model, "gpt-6.2-sol");
        assert!(codex.cost_today.unwrap_or(0.0) > 0.0);
        assert!(codex.cost_30d.unwrap_or(0.0) >= codex.cost_today.unwrap_or(0.0));
        assert!(codex.models.as_ref().unwrap()[0].cost_usd.unwrap_or(0.0) > 0.0);
        assert_eq!(codex_stats.fallback_plan.as_deref(), Some("pro"));
        assert_eq!(codex_stats.fallback_windows.len(), 1);
        assert_eq!(codex_stats.fallback_windows[0].used_percent, 42.0);

        // pi assertions (explicit recorded cost 0.02 is preserved)
        let pi = snap.get(&HarnessId::Pi).unwrap().usage.as_ref().unwrap();
        assert_eq!(pi.tokens_today, 500);
        assert_eq!(pi.cost_today, Some(0.02));
        assert_eq!(pi.cost_7d, Some(0.02));
        assert_eq!(pi.models.as_ref().unwrap()[0].model, "gpt-6-luna");
        assert_eq!(pi.models.as_ref().unwrap()[0].cost_usd, Some(0.02));

        // DSH assertions (tracks model + requests even when log omits tokens)
        let dsh = snap.get(&HarnessId::Dsh).unwrap().usage.as_ref().unwrap();
        assert_eq!(dsh.requests_7d, Some(1));
        assert_eq!(dsh.models.as_ref().unwrap()[0].model, "deepseek-v4-flash");
        assert_eq!(dsh.models.as_ref().unwrap()[0].share_percent, Some(100.0));

        let wb = snap
            .get(&HarnessId::Workbuddy)
            .unwrap()
            .usage
            .as_ref()
            .unwrap();
        assert_eq!(wb.tokens_today, 1100);
        assert_eq!(wb.requests_7d, Some(1));
        assert_eq!(wb.cache_hit_percent, Some(60.0));

        // Agy assertions (gemini-4-neon-xhigh matches canonical pricing)
        let agy = snap.get(&HarnessId::Agy).unwrap().usage.as_ref().unwrap();
        assert_eq!(agy.tokens_today, 1400);
        assert!(agy.cost_today.unwrap_or(0.0) > 0.0);
        assert_eq!(agy.models.as_ref().unwrap()[0].model, "gemini-4-neon-xhigh");
        assert!(agy.models.as_ref().unwrap()[0].cost_usd.unwrap_or(0.0) > 0.0);
    }
}
