<script lang="ts">
  import AnimatedNumber from './AnimatedNumber.svelte';
  import { fmt, type Dict } from '../lib/i18n';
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

  /** Monochrome ramp by rank (no per-harness brand colours): ink, then lighter greys. */
  const RANK_MIX = [88, 52, 30, 16];

  function colorForRank(idx: number): string {
    const pct = RANK_MIX[Math.min(idx, RANK_MIX.length - 1)];
    return `color-mix(in srgb, var(--text-1) ${pct}%, transparent)`;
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
        color: colorForRank(idx),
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
      windows: scope === 'all' ? windows.slice(0, 2) : windows,
      hasAny,
    };
  });

  function windowLabel(w: QuotaWindow): string {
    const period =
      w.kind === '5h' ? dict.fiveHours : w.kind === 'week' ? dict.week : w.kind === 'month' ? dict.month : '';
    return [w.label, period].filter(Boolean).join(' · ') || w.kind;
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
          {eng.displayName}
        </button>
      {/each}
    </div>

    {#if !summary.hasAny}
      <div class="empty-analytics">{dict.usageNoData}</div>
    {:else}
      <div class="kpi-row">
        <div class="kpi-box" title={dict.usageApiCostHint}>
          <span class="kpi-label">{dict.tokensToday}</span>
          <span class="kpi-val tnum"><AnimatedNumber value={summary.tokensToday} format={formatTokens} /></span>
          {#if summary.hasCost && summary.costToday > 0}
            <span class="kpi-cost tnum">≈{formatUsd(summary.costToday)}</span>
          {/if}
        </div>
        <div class="kpi-box" title={dict.usageApiCostHint}>
          <span class="kpi-label">{dict.usage7d}</span>
          <span class="kpi-val tnum"><AnimatedNumber value={summary.tokens7d} format={formatTokens} /></span>
          {#if summary.hasCost && summary.cost7d > 0}
            <span class="kpi-cost tnum">≈{formatUsd(summary.cost7d)}</span>
          {/if}
        </div>
        {#if summary.cacheHit !== null}
          <div class="kpi-box">
            <span class="kpi-label">{dict.usageCacheHit}</span>
            <span class="kpi-val tnum"><AnimatedNumber value={summary.cacheHit} format={(n) => `${Math.round(n)}%`} /></span>
          </div>
        {/if}
        <div class="spark-wrap" aria-hidden="true">
          {#each summary.daily as val, i (i)}
            <div
              class="spark-bar"
              class:today={i === summary.daily.length - 1}
              style={`height: ${Math.max(14, Math.round((val / summary.maxDaily) * 100))}%`}
              title={`${formatTokens(val)} tokens`}
            ></div>
          {/each}
        </div>
      </div>

      {#if summary.windows.length > 0}
        <div class="win-list">
          {#each summary.windows as item (item.engineId + item.w.kind + (item.w.label ?? ''))}
            <div class="win-row">
              <span class="win-label truncate">
                {scope === 'all' ? `${item.engineName} · ${windowLabel(item.w)}` : windowLabel(item.w)}
              </span>
              <div class="win-track">
                <div
                  class="win-fill"
                  class:high={item.w.usedPercent >= 92}
                  style={`transform: scaleX(${Math.min(100, Math.max(0, item.w.usedPercent)) / 100})`}
                ></div>
              </div>
              <span class="win-pct tnum"><AnimatedNumber value={item.w.usedPercent} format={(n) => `${Math.round(n)}%`} /></span>
            </div>
          {/each}
        </div>
      {/if}

      <div class="models">
        <div class="right-head">
          <span class="models-title">{dict.usageModelsTitle}</span>
          {#if summary.tokens30d > 0 || (summary.hasCost && summary.cost30d > 0)}
            <span class="models-total tnum" title={dict.usageApiCostHint}>
              {`${dict.usage30d} ${formatTokens(summary.tokens30d)}${summary.hasCost && summary.cost30d > 0 ? ` · ≈${formatUsd(summary.cost30d)}` : ''}`}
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
                <span class="model-stat tnum">
                  {m.tokens > 0 ? formatTokens(m.tokens) : fmt(dict.usageRequests, { n: m.requests })}
                </span>
                {#if m.costUsd > 0}
                  <span class="model-cost tnum" title={dict.usageApiCostHint}>{formatUsd(m.costUsd)}</span>
                {/if}
                <span class="model-share tnum"><AnimatedNumber value={m.share} format={(n) => `${Math.round(n)}%`} /></span>
              </div>
            {/each}
          </div>
        {:else}
          <div class="models-empty">{dict.usageNoData}</div>
        {/if}
      </div>
    {/if}
  </div>
</section>

<style>
  .analytics-card {
    display: flex;
    flex-direction: column;
    gap: 14px;
    padding: 12px;
  }

  .scope-strip {
    display: flex;
    align-items: center;
    gap: 4px;
    overflow-x: auto;
    margin: -2px 0 0;
    -webkit-mask-image: linear-gradient(to right, #000 calc(100% - 16px), transparent);
    mask-image: linear-gradient(to right, #000 calc(100% - 16px), transparent);
  }

  .scope-pill {
    display: inline-flex;
    align-items: center;
    height: 26px;
    padding: 0 10px;
    border-radius: var(--radius-full);
    background: transparent;
    font-size: var(--fs-footnote);
    font-weight: var(--fw-medium);
    color: var(--text-2);
    white-space: nowrap;
    flex-shrink: 0;
    transition:
      background-color var(--dur-quick) var(--ease-out),
      color var(--dur-quick) var(--ease-out),
      transform var(--dur-quick) var(--ease-spring);
  }
  .scope-pill:hover:not(.active) {
    background: var(--hover-overlay);
    color: var(--text-1);
  }
  .scope-pill.active {
    background: var(--select-soft);
    color: var(--text-1);
  }

  .empty-analytics {
    padding: 16px 4px;
    text-align: center;
    font-size: var(--fs-footnote);
    color: var(--text-3);
  }

  .kpi-row {
    display: flex;
    align-items: flex-end;
    gap: 16px;
  }
  .kpi-box {
    display: flex;
    flex-direction: column;
    gap: 2px;
    min-width: 0;
  }
  .kpi-label {
    font-size: var(--fs-caption);
    color: var(--text-3);
    white-space: nowrap;
  }
  .kpi-val {
    font-size: var(--fs-display);
    font-weight: var(--fw-semibold);
    letter-spacing: -0.01em;
    color: var(--text-1);
    line-height: 1.2;
  }
  .kpi-cost {
    font-size: var(--fs-caption);
    color: var(--text-2);
    line-height: 1.2;
  }

  .spark-wrap {
    flex: 1;
    min-width: 56px;
    display: flex;
    align-items: flex-end;
    gap: 3px;
    height: 28px;
    margin-bottom: 3px;
  }
  .spark-bar {
    flex: 1;
    border-radius: 2px;
    background: color-mix(in srgb, var(--text-1) 16%, transparent);
    transition: height var(--dur-std) var(--ease-spring);
  }
  .spark-bar.today {
    background: color-mix(in srgb, var(--text-1) 72%, transparent);
  }

  .win-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding-top: 12px;
    border-top: 0.5px solid var(--divider);
  }
  .win-row {
    display: grid;
    grid-template-columns: minmax(0, 1fr) 96px 36px;
    align-items: center;
    gap: 10px;
    font-size: var(--fs-footnote);
  }
  .win-label {
    color: var(--text-2);
  }
  .win-pct {
    color: var(--text-1);
    font-weight: var(--fw-medium);
    text-align: right;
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
    background: var(--ink);
    transform-origin: left center;
    transition: transform var(--dur-value) var(--ease-spring);
    animation: growX var(--dur-grow) var(--ease-out);
  }
  .win-fill.high {
    background: var(--err);
  }

  .models {
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding-top: 12px;
    border-top: 0.5px solid var(--divider);
    min-width: 0;
  }
  .right-head {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
    font-size: var(--fs-footnote);
  }
  .models-title {
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }
  .models-total {
    color: var(--text-3);
    white-space: nowrap;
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
    gap: 6px;
  }
  .model-row {
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: var(--fs-footnote);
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
  }
  .model-stat {
    color: var(--text-3);
    flex-shrink: 0;
  }
  .model-cost {
    color: var(--text-2);
    flex-shrink: 0;
  }
  .model-share {
    width: 34px;
    text-align: right;
    font-weight: var(--fw-medium);
    color: var(--text-2);
    flex-shrink: 0;
  }

  .models-empty {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    padding: 8px 0;
  }
</style>
