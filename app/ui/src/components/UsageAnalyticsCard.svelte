<script lang="ts">
  import AnimatedNumber from './AnimatedNumber.svelte';
  import { fmt, type Dict } from '../lib/i18n';
  import { engineAccent } from '../lib/engineGlyphs';
  import type { EngineRowDto, QuotaModelUsage, QuotaWindow } from '../lib/types';
  import Icon from './Icons.svelte';

  let {
    dict,
    engines,
    busyRefresh = false,
    onRefresh,
  }: {
    dict: Dict;
    engines: EngineRowDto[];
    busyRefresh?: boolean;
    onRefresh?: () => void;
  } = $props();

  let scope = $state<string>('all');

  interface AggModel {
    key: string;
    model: string;
    engineId: string;
    tokens: number;
    requests: number;
    costUsd: number;
    share: number;
    color: string;
  }

  const FALLBACK_COLORS = ['#0B8F78', '#C25E3A', '#3157F0', '#CF3D8E', '#7A45E0', '#6366F1'];

  function colorForEngine(engineId: string, idx: number): string {
    const dark =
      typeof window !== 'undefined' &&
      window.matchMedia?.('(prefers-color-scheme: dark)').matches;
    const acc = engineAccent(engineId, Boolean(dark));
    return acc || FALLBACK_COLORS[idx % FALLBACK_COLORS.length];
  }

  function formatTokens(n: number): string {
    if (n >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(1)}B`;
    if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
    if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k`;
    return `${n}`;
  }

  function formatUsd(usd: number): string {
    if (!Number.isFinite(usd) || usd <= 0) return '$0';
    if (usd >= 1000) return `$${(usd / 1000).toFixed(2)}k`;
    if (usd >= 100) return `$${usd.toFixed(0)}`;
    if (usd >= 10) return `$${usd.toFixed(1)}`;
    if (usd >= 0.01) return `$${usd.toFixed(2)}`;
    return `$${usd.toFixed(3)}`;
  }

  function shortModelName(raw: string): string {
    return raw.replace(/^claude-/, '').replace(/-\d{8}$/, '');
  }

  let enginesWithData = $derived(
    engines.filter(
      (e) =>
        e.installed &&
        (e.quota?.usage || (e.quota?.windows && e.quota.windows.length > 0)),
    ),
  );

  let selectedEngines = $derived(
    scope === 'all' ? engines : engines.filter((e) => e.id === scope),
  );

  let summary = $derived.by(() => {
    let tokensToday = 0;
    let tokens7d = 0;
    let tokens30d = 0;
    let costToday = 0;
    let cost7d = 0;
    let cost30d = 0;
    let hasCost = false;
    let requests7d = 0;
    let daily = [0, 0, 0, 0, 0, 0, 0];
    let cacheWeighted = 0;
    let cacheWeight = 0;
    const modelMap = new Map<
      string,
      { model: string; engineId: string; tokens: number; requests: number; costUsd: number }
    >();
    const windows: Array<{ engineId: string; engineName: string; w: QuotaWindow }> = [];

    for (const eng of selectedEngines) {
      const q = eng.quota;
      if (!q) continue;
      for (const w of q.windows ?? []) {
        windows.push({ engineId: eng.id, engineName: eng.displayName, w });
      }
      const u = q.usage;
      if (!u) continue;
      tokensToday += u.tokensToday ?? 0;
      const d7 = u.tokens7d ?? u.daily.reduce((a, b) => a + b, 0);
      tokens7d += d7;
      tokens30d += u.tokens30d ?? d7;
      if (typeof u.costToday === 'number' && u.costToday > 0) {
        costToday += u.costToday;
        hasCost = true;
      }
      if (typeof u.cost7d === 'number' && u.cost7d > 0) {
        cost7d += u.cost7d;
        hasCost = true;
      }
      if (typeof u.cost30d === 'number' && u.cost30d > 0) {
        cost30d += u.cost30d;
        hasCost = true;
      } else if (typeof u.cost7d === 'number' && u.cost7d > 0) {
        cost30d += u.cost7d;
      }
      requests7d += u.requests7d ?? 0;
      for (let i = 0; i < 7; i++) {
        daily[i] += u.daily[i] ?? 0;
      }
      if (typeof u.cacheHitPercent === 'number' && d7 > 0) {
        cacheWeighted += u.cacheHitPercent * d7;
        cacheWeight += d7;
      }
      for (const m of (u.models ?? []) as QuotaModelUsage[]) {
        const key = scope === 'all' ? `${eng.id}:${m.model}` : m.model;
        const mCost = typeof m.costUsd === 'number' && m.costUsd > 0 ? m.costUsd : 0;
        if (mCost > 0) hasCost = true;
        const prev = modelMap.get(key);
        if (prev) {
          prev.tokens += m.tokens;
          prev.requests += m.requests;
          prev.costUsd += mCost;
        } else {
          modelMap.set(key, {
            model: m.model,
            engineId: eng.id,
            tokens: m.tokens,
            requests: m.requests,
            costUsd: mCost,
          });
        }
      }
    }

    const rawModels = Array.from(modelMap.values()).sort(
      (a, b) => b.tokens - a.tokens || b.requests - a.requests,
    );
    const totalModelTokens = rawModels.reduce((s, m) => s + m.tokens, 0);
    const totalModelReqs = rawModels.reduce((s, m) => s + m.requests, 0);

    const models: AggModel[] = rawModels.slice(0, 4).map((m, idx) => {
      const share =
        totalModelTokens > 0
          ? Math.round((m.tokens / totalModelTokens) * 1000) / 10
          : totalModelReqs > 0
            ? Math.round((m.requests / totalModelReqs) * 1000) / 10
            : 0;
      return {
        key: `${m.engineId}:${m.model}`,
        model: m.model,
        engineId: m.engineId,
        tokens: m.tokens,
        requests: m.requests,
        costUsd: m.costUsd,
        share,
        color: colorForEngine(m.engineId, idx),
      };
    });

    const maxDaily = Math.max(1, ...daily);
    const cacheHit = cacheWeight > 0 ? Math.round((cacheWeighted / cacheWeight) * 10) / 10 : null;
    const hasAny =
      tokensToday > 0 || tokens7d > 0 || tokens30d > 0 || models.length > 0 || windows.length > 0;

    return {
      tokensToday,
      tokens7d,
      tokens30d,
      costToday,
      cost7d,
      cost30d,
      hasCost,
      requests7d,
      daily,
      maxDaily,
      cacheHit,
      models,
      windows: windows.slice(0, 2),
      hasAny,
    };
  });

  function windowLabel(w: QuotaWindow): string {
    if (w.kind === '5h') return dict.fiveHours;
    if (w.kind === 'week') return dict.week;
    if (w.kind === 'month') return dict.month;
    return w.label ?? w.kind;
  }
</script>

<section class="section">
  <div class="section-head">
    <span class="section-title">{dict.usageAnalyticsTitle}</span>
    {#if onRefresh}
      <button
        type="button"
        class="link-action"
        disabled={busyRefresh}
        onclick={onRefresh}
      >
        <Icon name="refresh" size={11.5} className={busyRefresh ? 'spin' : ''} />
        {dict.usageRefresh}
      </button>
    {/if}
  </div>

  <div class="card analytics-card">
    <div class="scope-strip" role="tablist" aria-label={dict.usageAnalyticsTitle}>
      <button
        type="button"
        role="tab"
        aria-selected={scope === 'all'}
        class="scope-pill press-sm"
        class:active={scope === 'all'}
        onclick={() => (scope = 'all')}
      >
        {dict.usageOverview}
      </button>
      {#each enginesWithData as eng (eng.id)}
        <button
          type="button"
          role="tab"
          aria-selected={scope === eng.id}
          class="scope-pill press-sm"
          class:active={scope === eng.id}
          onclick={() => (scope = eng.id)}
        >
          <span class="scope-dot" style={`background: ${colorForEngine(eng.id, 0)}`}></span>
          {eng.displayName}
        </button>
      {/each}
    </div>

    {#if !summary.hasAny}
      <div class="empty-analytics">{dict.usageNoData}</div>
    {:else}
      <div class="split-grid">
        <!-- Left column: Quota windows + token KPIs + 7d sparkline -->
        <div class="left-col">
          {#if summary.windows.length > 0}
            <div class="win-list">
              {#each summary.windows as item (item.engineId + item.w.kind + (item.w.label ?? ''))}
                <div class="win-row">
                  <div class="win-meta">
                    <span class="win-label truncate">
                      {#if scope === 'all'}{item.engineName} · {/if}{windowLabel(item.w)}
                    </span>
                    <span class="win-pct mono"><AnimatedNumber value={item.w.usedPercent} format={(n) => `${Math.round(n)}%`} /></span>
                  </div>
                  <div class="win-track">
                    <div
                      class="win-fill"
                      style={`transform: scaleX(${Math.min(100, Math.max(0, item.w.usedPercent)) / 100}); background: ${colorForEngine(item.engineId, 0)}`}
                    ></div>
                  </div>
                </div>
              {/each}
            </div>
          {/if}

          <div class="kpi-pair">
            <div class="kpi-box" title={dict.usageApiCostHint}>
              <span class="kpi-label">{dict.tokensToday}</span>
              <span class="kpi-val mono"><AnimatedNumber value={summary.tokensToday} format={formatTokens} /></span>
              {#if summary.hasCost && summary.costToday > 0}
                <span class="kpi-cost mono">≈{formatUsd(summary.costToday)}</span>
              {/if}
            </div>
            <div class="kpi-box" title={dict.usageApiCostHint}>
              <span class="kpi-label">{dict.usage7d}</span>
              <span class="kpi-val mono"><AnimatedNumber value={summary.tokens7d} format={formatTokens} /></span>
              {#if summary.hasCost && summary.cost7d > 0}
                <span class="kpi-cost mono">≈{formatUsd(summary.cost7d)}</span>
              {/if}
            </div>
          </div>

          <div class="spark-wrap" aria-hidden="true">
            {#each summary.daily as val, i (i)}
              <div
                class="spark-bar"
                style={`height: ${Math.max(14, Math.round((val / summary.maxDaily) * 100))}%`}
                title={`${formatTokens(val)} tokens`}
              ></div>
            {/each}
          </div>

          {#if summary.cacheHit !== null}
            <div class="cache-badge mono">
              <span>{dict.usageCacheHit}</span>
              <strong><AnimatedNumber value={summary.cacheHit} format={(n) => `${Math.round(n)}%`} /></strong>
            </div>
          {/if}
        </div>

        <!-- Right column: CCS-style models distribution -->
        <div class="right-col">
          <div class="right-head">
            <span class="models-title">{dict.usageModelsTitle}</span>
            {#if summary.tokens30d > 0 || (summary.hasCost && summary.cost30d > 0)}
              <span class="subtle mono" title={dict.usageApiCostHint}>
                {dict.usage30d} {formatTokens(summary.tokens30d)}{#if summary.hasCost && summary.cost30d > 0} · ≈{formatUsd(summary.cost30d)}{/if}
              </span>
            {/if}
          </div>

          {#if summary.models.length > 0}
            <div class="seg-bar" aria-hidden="true">
              {#each summary.models as m (m.key)}
                <div
                  class="seg-part"
                  style={`width: ${Math.max(6, m.share)}%; background: ${m.color}`}
                  title={`${m.model}: ${m.share}%`}
                ></div>
              {/each}
            </div>

            <div class="model-list">
              {#each summary.models as m (m.key)}
                <div class="model-row" title={m.model}>
                  <span class="model-dot" style={`background: ${m.color}`}></span>
                  <span class="model-name truncate">{shortModelName(m.model)}</span>
                  <span class="model-stat mono">
                    {m.tokens > 0 ? formatTokens(m.tokens) : fmt(dict.usageRequests, { n: m.requests })}
                  </span>
                  {#if m.costUsd > 0}
                    <span class="model-cost mono" title={dict.usageApiCostHint}>{formatUsd(m.costUsd)}</span>
                  {/if}
                  <span class="model-share mono"><AnimatedNumber value={m.share} format={(n) => `${Math.round(n)}%`} /></span>
                </div>
              {/each}
            </div>
          {:else}
            <div class="models-empty">{dict.usageNoData}</div>
          {/if}
        </div>
      </div>
    {/if}
  </div>
</section>

<style>
  .analytics-card {
    display: flex;
    flex-direction: column;
    gap: 10px;
    padding: 11px 12px;
  }

  .scope-strip {
    display: flex;
    align-items: center;
    gap: 5px;
    overflow-x: auto;
    scrollbar-width: none;
    padding-bottom: 2px;
  }
  .scope-strip::-webkit-scrollbar {
    display: none;
  }

  .scope-pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    height: 24px;
    padding: 0 9px;
    border-radius: var(--radius-full);
    background: var(--surface);
    border: 0.5px solid transparent;
    font-size: var(--fs-caption);
    font-weight: 500;
    color: var(--text-2);
    white-space: nowrap;
    flex-shrink: 0;
    transition:
      background-color var(--dur-quick) var(--ease-out),
      color var(--dur-quick) var(--ease-out),
      border-color var(--dur-quick) var(--ease-out),
      transform var(--dur-quick) var(--ease-spring);
  }
  .scope-pill:hover:not(.active) {
    background: var(--surface-hover);
    color: var(--text-1);
  }
  .scope-pill.active {
    background: var(--primary-bg);
    color: var(--primary-fg);
    border-color: transparent;
    font-weight: 600;
  }

  .scope-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    flex-shrink: 0;
  }

  .empty-analytics {
    padding: 10px 4px;
    text-align: center;
    font-size: var(--fs-caption);
    color: var(--text-3);
  }

  .split-grid {
    display: grid;
    grid-template-columns: 128px 1fr;
    gap: 12px;
    align-items: stretch;
  }

  .left-col {
    display: flex;
    flex-direction: column;
    gap: 7px;
    padding-right: 11px;
    border-right: 0.5px solid var(--divider);
  }

  .win-list {
    display: flex;
    flex-direction: column;
    gap: 5px;
  }
  .win-row {
    display: flex;
    flex-direction: column;
    gap: 3px;
  }
  .win-meta {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 4px;
    font-size: var(--fs-micro);
  }
  .win-label {
    color: var(--text-2);
  }
  .win-pct {
    color: var(--text-1);
    font-weight: 600;
  }
  .win-track {
    height: 4px;
    border-radius: var(--radius-full);
    background: var(--surface-hover);
    overflow: hidden;
  }
  .win-fill {
    width: 100%;
    height: 100%;
    transform-origin: left center;
    transition: transform var(--dur-value) var(--ease-spring);
    animation: growX var(--dur-grow) var(--ease-out);
  }

  .kpi-pair {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 6px;
  }
  .kpi-box {
    display: flex;
    flex-direction: column;
    gap: 1px;
  }
  .kpi-label {
    font-size: 10px;
    color: var(--text-3);
  }
  .kpi-val {
    font-size: var(--fs-title);
    font-weight: 700;
    color: var(--text-1);
    line-height: 1.2;
  }
  .kpi-cost {
    font-size: 10px;
    font-weight: 600;
    color: var(--accent);
    line-height: 1.2;
  }

  .spark-wrap {
    display: flex;
    align-items: flex-end;
    gap: 3px;
    height: 22px;
    padding-top: 2px;
  }
  .spark-bar {
    flex: 1;
    border-radius: 3px;
    background: color-mix(in srgb, var(--accent) 68%, transparent);
    transition: height var(--dur-std) var(--ease-spring);
  }

  .cache-badge {
    display: inline-flex;
    align-items: center;
    justify-content: space-between;
    gap: 4px;
    padding: 2px 7px;
    border-radius: var(--radius-full);
    background: var(--ok-soft);
    color: var(--ok);
    font-size: 10px;
  }

  .right-col {
    display: flex;
    flex-direction: column;
    gap: 7px;
    min-width: 0;
  }
  .right-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
    font-size: var(--fs-micro);
  }
  .models-title {
    font-weight: 600;
    color: var(--text-2);
  }

  .seg-bar {
    display: flex;
    gap: 2px;
    height: 6px;
    border-radius: var(--radius-full);
    overflow: hidden;
    background: var(--surface);
  }
  .seg-part {
    height: 100%;
    border-radius: var(--radius-full);
    transition: width var(--dur-value) var(--ease-spring);
  }

  .model-list {
    display: flex;
    flex-direction: column;
    gap: 5px;
  }
  .model-row {
    display: flex;
    align-items: center;
    gap: 5px;
    font-size: var(--fs-caption);
    min-width: 0;
  }
  .model-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    flex-shrink: 0;
  }
  .model-name {
    flex: 1;
    min-width: 0;
    color: var(--text-1);
    font-weight: 500;
  }
  .model-stat {
    font-size: var(--fs-micro);
    color: var(--text-3);
    flex-shrink: 0;
  }
  .model-cost {
    font-size: var(--fs-micro);
    font-weight: 600;
    color: var(--accent);
    flex-shrink: 0;
  }
  .model-share {
    width: 28px;
    text-align: right;
    font-size: var(--fs-micro);
    font-weight: 600;
    color: var(--text-2);
    flex-shrink: 0;
  }

  .models-empty {
    font-size: var(--fs-caption);
    color: var(--text-3);
    padding: 8px 0;
  }
</style>
