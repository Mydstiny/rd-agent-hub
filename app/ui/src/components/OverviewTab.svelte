<script lang="ts">
  import AnimatedNumber from './AnimatedNumber.svelte';
  import { flip } from 'svelte/animate';
  import { fmt, type Dict, type Locale } from '../lib/i18n';
  import { DUR, EASE, expand, fadeQuick, pop, reducedMotion } from '../lib/motion';
  import type {
    ActiveSessionDto,
    EngineRowDto,
    HubSnapshotDto,
    PairAddress,
    QuotaDto,
    QuotaWindow,
  } from '../lib/types';
  import EngineBadge from './EngineBadge.svelte';
  import Icon from './Icons.svelte';
  import RefreshButton from './RefreshButton.svelte';
  import SegmentedControl from './SegmentedControl.svelte';
  import Toggle from './Toggle.svelte';
  import UsageAnalyticsCard from './UsageAnalyticsCard.svelte';

  let {
    dict,
    locale,
    snapshot,
    busyAction,
    onRescanEngines,
    onRefreshUsage,
    onToggleEngine,
    onSetEngineSource,
    onSaveEnginePath,
    onSignIn,
    onGoPair,
    onNotify,
    onError,
  }: {
    dict: Dict;
    locale: Locale;
    snapshot: HubSnapshotDto;
    busyAction: string | null;
    onRescanEngines: () => Promise<boolean>;
    onRefreshUsage?: () => Promise<boolean>;
    onToggleEngine: (engine: EngineRowDto, enabled: boolean) => void;
    onSetEngineSource: (engineId: string, source: string) => void;
    onSaveEnginePath: (engineId: string, path: string) => void;
    onSignIn: (engineId: string, cancel: boolean) => void;
    onGoPair: () => void;
    onNotify: (msg: string) => void;
    onError: (err: unknown) => void;
  } = $props();

  let rescanning = $state(false);
  let expandedEngine = $state<string | null>(null);
  let pathDrafts = $state<Record<string, string>>({});
  let copiedEndpoint = $state<string | null>(null);
  let showAllAddresses = $state(false);
  let sessionFilter = $state<'all' | 'running'>('all');

  const flipParams = { duration: () => (reducedMotion() ? 0 : DUR.std), easing: EASE.out };

  // "Running" rows come from the Hub, filtered over every session before paging and with the
  // same predicate as `activeSessionsCount`, so the number on the pill matches the rows. The
  // local filter is only a fallback for an older backend without `activeSessions`.
  let filteredSessions = $derived(
    sessionFilter === 'running'
      ? (snapshot.activeSessions ??
          snapshot.recentSessions.filter(
            (s) =>
              s.status === 'running' ||
              s.status === 'awaiting_approval' ||
              s.status === 'awaiting_input',
          ))
      : snapshot.recentSessions,
  );

  let primaryAddresses = $derived(
    snapshot.addresses.filter((a) => !a.h.includes(':') && a.t !== 'other'),
  );
  let secondaryAddresses = $derived(
    snapshot.addresses.filter((a) => a.h.includes(':') || a.t === 'other'),
  );
  let visibleAddresses = $derived(
    showAllAddresses || primaryAddresses.length === 0
      ? snapshot.addresses
      : primaryAddresses,
  );

  let readyEnginesCount = $derived(
    snapshot.engines.filter((e) => e.installed && e.enabled && !e.signedOut).length,
  );

  let sortedEngines = $derived(
    [...snapshot.engines].sort((a, b) => {
      if (a.runningSessions !== b.runningSessions) return b.runningSessions - a.runningSessions;
      if (a.installed !== b.installed) return a.installed ? -1 : 1;
      return 0;
    }),
  );

  function addrTag(addr: PairAddress): string {
    if (addr.t === 'lan') return dict.networkLan;
    if (addr.t === 'tailscale') return 'Tailscale';
    if (addr.t === 'easytier') return 'EasyTier';
    if (addr.t === 'wireguard') return 'WireGuard';
    return dict.networkOther;
  }

  function isMeshAddr(addr: PairAddress): boolean {
    return addr.t === 'tailscale' || addr.t === 'easytier' || addr.t === 'wireguard';
  }

  async function copyEndpoint(addr: PairAddress) {
    const text = `${addr.h}:${snapshot.port}`;
    try {
      await navigator.clipboard.writeText(text);
      copiedEndpoint = addr.h;
      onNotify(`${dict.networkCopied} · ${text}`);
      setTimeout(() => {
        if (copiedEndpoint === addr.h) copiedEndpoint = null;
      }, 1600);
    } catch {
      onError(dict.errClipboard);
    }
  }

  function toggleExpand(eng: EngineRowDto) {
    if (expandedEngine === eng.id) {
      expandedEngine = null;
    } else {
      expandedEngine = eng.id;
      pathDrafts = { ...pathDrafts, [eng.id]: eng.manualPath || eng.executable || '' };
    }
  }

  function formatTokens(n: number): string {
    if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
    if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k`;
    return `${n}`;
  }

  /** Quota timestamps are epoch ms; tolerate seconds from older adapters. */
  function toMs(ts: number): number {
    return ts < 1e12 ? ts * 1000 : ts;
  }

  function formatReset(ts: number): string {
    const ms = toMs(ts);
    const d = new Date(ms);
    const lang = locale === 'zh-CN' ? 'zh-CN' : 'en-US';
    if (ms - Date.now() < 20 * 3600 * 1000) {
      return d.toLocaleTimeString(lang, { hour: '2-digit', minute: '2-digit', hour12: false });
    }
    return d.toLocaleDateString(lang, { month: 'short', day: 'numeric' });
  }

  function windowLabel(w: QuotaWindow): string {
    if (w.kind === '5h') return dict.fiveHours;
    if (w.kind === 'week') return dict.week;
    if (w.kind === 'month') return dict.month;
    return w.label ?? w.kind;
  }

  function fullWindowLabel(w: QuotaWindow): string {
    return w.label && w.kind !== 'other' ? `${w.label} · ${windowLabel(w)}` : windowLabel(w);
  }

  function desktopOnly(eng: EngineRowDto): boolean {
    return !eng.installed && eng.apps.includes('desktop');
  }

  /** With a command line and a desktop app of different versions: which one runs. */
  function engineInUse(eng: EngineRowDto): string | null {
    const { cliVersion: cli, desktopVersion: desktop } = eng;
    if ((!cli && !desktop) || eng.manualPath) return null;
    const usesDesktop = eng.version === desktop && desktop !== cli;
    const name = (d: boolean) => (d ? dict.engineSourceDesktop : dict.engineSourceCli);
    const other = usesDesktop ? cli : desktop;
    return fmt(other ? dict.engineInUse : dict.engineInUseOnly, {
      app: name(usesDesktop),
      version: (usesDesktop ? desktop : cli) ?? '',
      other: name(!usesDesktop),
      otherVersion: other ?? '',
    });
  }

  function windowTitle(w: QuotaWindow): string {
    const head = `${fullWindowLabel(w)} · ${Math.round(w.usedPercent)}%`;
    return w.resetsAt ? `${head} · ${fmt(dict.quotaResetsAt, { time: formatReset(w.resetsAt) })}` : head;
  }

  type QuotaView =
    | { kind: 'bars'; windows: QuotaWindow[] }
    | { kind: 'usage'; text: string }
    | { kind: 'note'; text: string; tone: 'muted' | 'warn' }
    | { kind: 'none' };

  function quotaView(q: QuotaDto | null | undefined): QuotaView {
    if (!q) return { kind: 'none' };
    if (q.limited) {
      const text = q.limited.resetsAt
        ? fmt(dict.quotaLimitedUntil, { time: formatReset(q.limited.resetsAt) })
        : dict.quotaLimited;
      return { kind: 'note', text, tone: 'warn' };
    }
    if (q.state === 'unavailable') return { kind: 'note', text: dict.quotaUnavailable, tone: 'muted' };
    if (q.state === 'needs_run') return { kind: 'note', text: dict.quotaNeedsRun, tone: 'muted' };
    if (q.windows.length > 0) return { kind: 'bars', windows: q.windows.slice(0, 2) };
    if (q.usage) {
      return { kind: 'usage', text: `${dict.tokensToday} ${formatTokens(q.usage.tokensToday)}` };
    }
    return { kind: 'none' };
  }

  function sessionStatusMeta(s: ActiveSessionDto): { label: string; tone: string } {
    if (s.status === 'running') return { label: dict.sessionRunning, tone: 'accent' };
    if (s.status === 'awaiting_approval') return { label: dict.sessionApproval, tone: 'warn' };
    if (s.status === 'awaiting_input') return { label: dict.sessionInput, tone: 'warn' };
    if (s.status === 'error') return { label: dict.sessionError, tone: 'err' };
    return { label: dict.sessionIdle, tone: 'muted' };
  }

  function sessionTitle(s: ActiveSessionDto): string {
    if (!s.title || s.title.trim() === '' || s.title === 'session.untitled') {
      return dict.untitledSession;
    }
    return s.title;
  }

  function barTone(pct: number): string {
    if (pct >= 92) return 'err';
    if (pct >= 80) return 'warn';
    return 'ok';
  }
</script>

<div class="tab-pane">
  <!-- Hero status + reachable addresses -->
  <section class="hero-card">
    <div class="hero-top">
      <div class="hero-status">
        <span
          class="pulse-dot"
          class:online={snapshot.listening && !snapshot.paused}
          class:paused={snapshot.listening && snapshot.paused}
          class:err={!snapshot.listening}
        ></span>
        <div class="hero-status-text">
          <div class="hero-headline">
            {#if !snapshot.listening}
              {dict.statusListenError}
            {:else if snapshot.paused}
              {dict.statusPaused}
            {:else if snapshot.activeConnections > 0}
              <AnimatedNumber value={snapshot.activeConnections} /> {dict.statusDevicesSuffix}
            {:else}
              {dict.statusOnline} · {dict.statusNoDevices}
            {/if}
          </div>
          <div class="hero-sub tnum">
            {dict.statusListening} :{snapshot.port} · <AnimatedNumber value={readyEnginesCount} />/{snapshot.engines.length} {dict.enginesReadyCount}
          </div>
        </div>
      </div>

      <button type="button" class="btn accent-soft sm" onclick={onGoPair}>
        <Icon name="qr" size={12.5} />
        {dict.tabPair}
      </button>
    </div>

    <div class="endpoints-wrap">
      {#if snapshot.addresses.length === 0}
        <div class="endpoint-empty">{dict.noEndpoints}</div>
      {:else}
        {#each visibleAddresses as addr (addr.t + ':' + addr.h)}
          {@const mesh = isMeshAddr(addr)}
          {@const copied = copiedEndpoint === addr.h}
          <button
            type="button"
            class="endpoint-pill press-sm"
            class:mesh
            class:copied
            onclick={() => copyEndpoint(addr)}
            title={`${addr.h}:${snapshot.port}`}
          >
            <Icon name={copied ? 'check' : mesh ? 'network' : 'wifi'} size={11.5} />
            <span class="ep-kind">{addrTag(addr)}</span>
            <span class="ep-ip mono">{addr.h}</span>
          </button>
        {/each}
        {#if secondaryAddresses.length > 0 && primaryAddresses.length > 0}
          <button
            type="button"
            class="endpoint-more press-sm"
            aria-expanded={showAllAddresses}
            onclick={() => (showAllAddresses = !showAllAddresses)}
          >
            {showAllAddresses
              ? dict.endpointsLess
              : fmt(dict.endpointsMore, { n: secondaryAddresses.length })}
          </button>
        {/if}
      {/if}
    </div>
  </section>

  <!-- CCS-style quota & model distribution analytics -->
  <UsageAnalyticsCard
    {dict}
    engines={snapshot.engines}
    onRefresh={onRefreshUsage}
  />

  <!-- Local coding AIs -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.enginesTitle}</span>
      <RefreshButton
        label={dict.rescan}
        doneLabel={dict.rescanDone}
        action={onRescanEngines}
        onbusychange={(b) => (rescanning = b)}
      />
    </div>

    <div class="group-card">
      {#each sortedEngines as eng (eng.id)}
        {@const open = expandedEngine === eng.id}
        {@const qv = quotaView(eng.quota)}
        <div class="engine-item" class:open animate:flip={flipParams}>
          <button
            type="button"
            class="engine-row focus-inset"
            onclick={() => toggleExpand(eng)}
            aria-expanded={open}
          >
            <EngineBadge
              engineId={eng.id}
              size={30}
              running={eng.runningSessions > 0}
              dimmed={!eng.installed || !eng.enabled}
            />

            <div class="engine-info">
              <div class="engine-name-row">
                <span class="engine-name truncate">{eng.displayName}</span>
                {#if eng.quota?.plan}
                  <span class="ver-pill" title={dict.quotaPlan}>{eng.quota.plan}</span>
                {/if}
                {#if eng.untested}
                  <span class="state-chip warn">{dict.engineUntested}</span>
                {/if}
              </div>

              <div class="engine-meta">
                {#if !eng.installed}
                  <span class="subtle">{desktopOnly(eng) ? dict.engineDesktopOnly : dict.engineMissing}</span>
                {:else if eng.signedOut}
                  <span class="meta-err truncate">{dict.engineSignedOut}</span>
                {:else if eng.state === 'error'}
                  <span class="meta-err truncate">{dict.engineError}</span>
                {:else if !eng.enabled}
                  <span class="subtle">{dict.engineDisabled}</span>
                {:else if eng.runningSessions > 0}
                  <span class="meta-live">
                    <span class="mini-dot pulse-loop"></span>
                    {eng.runningSessions} {dict.engineRunning}
                  </span>
                {:else}
                  <span class="meta-ok">{dict.engineReady}</span>
                {/if}
                {#if eng.version}
                  <span class="meta-ver tnum truncate">
                    ·
                    {#key eng.version}
                      <span class="ver-text" class:shimmer={rescanning} in:fadeQuick>{eng.version}</span>
                    {/key}
                  </span>
                {/if}
              </div>
            </div>

            {#if qv.kind === 'bars'}
              <div class="quota-mini-stack">
                {#each qv.windows as w (w.kind + (w.label ?? ''))}
                  <div class="quota-mini-row" title={windowTitle(w)}>
                    <span class="quota-kind">{windowLabel(w)}</span>
                    <div class="quota-bar">
                      <div
                        class={`quota-fill ${barTone(w.usedPercent)}`}
                        style={`transform: scaleX(${Math.min(100, Math.max(0, w.usedPercent)) / 100})`}
                      ></div>
                    </div>
                    <span class="quota-pct mono"><AnimatedNumber value={w.usedPercent} format={(n) => `${Math.round(n)}%`} /></span>
                  </div>
                {/each}
              </div>
            {:else if qv.kind === 'usage'}
              <span class="usage-chip">{qv.text}</span>
            {:else if qv.kind === 'note'}
              <span class="quota-note truncate" class:warn={qv.tone === 'warn'} title={qv.text}>
                {qv.text}
              </span>
            {/if}

            <span class="chevron" class:rotated={open} aria-hidden="true">
              <Icon name="chevron-right" size={13} />
            </span>
          </button>

          {#if open}
            <div class="engine-drawer" transition:expand>
              <div class="drawer-inner">
                {#if eng.id === 'pi'}
                  <div class="pi-hint">
                    <Icon name="shield" size={12} />
                    <span>{dict.piNativeHint}</span>
                  </div>
                {/if}
                {#if eng.signedOut && eng.supportsSignIn}
                  <div class="drawer-row">
                    <span class="drawer-label">
                      {eng.signingIn ? dict.engineSigningIn : dict.engineSignedOut}
                    </span>
                    <button
                      type="button"
                      class={`btn sm ${eng.signingIn ? 'ghost' : 'accent'}`}
                      aria-label={`${eng.signingIn ? dict.cancel : dict.engineSignIn} · ${eng.displayName}`}
                      onclick={() => onSignIn(eng.id, eng.signingIn)}
                    >
                      {eng.signingIn ? dict.cancel : dict.engineSignIn}
                    </button>
                  </div>
                {/if}
                {#if eng.id === 'agy' && desktopOnly(eng)}
                  <div class="pi-hint">
                    <Icon name="shield" size={12} />
                    <span>{dict.engineAgyDesktopHint}</span>
                  </div>
                {/if}
                {#if qv.kind === 'bars' && eng.quota && eng.quota.windows.length > 2}
                  <div class="drawer-quota">
                    {#each eng.quota.windows as w (w.kind + (w.label ?? ''))}
                      <div class="drawer-quota-row" title={windowTitle(w)}>
                        <span class="path-label truncate">{fullWindowLabel(w)}</span>
                        <div class="quota-bar">
                          <div
                            class={`quota-fill ${barTone(w.usedPercent)}`}
                            style={`transform: scaleX(${Math.min(100, Math.max(0, w.usedPercent)) / 100})`}
                          ></div>
                        </div>
                        <span class="quota-pct mono">{Math.round(w.usedPercent)}%</span>
                      </div>
                    {/each}
                  </div>
                {/if}
                {#if eng.apps.length > 1}
                  <div class="drawer-path">
                    <span class="path-label">{dict.engineSourceLabel}</span>
                    <SegmentedControl
                      options={[
                        { value: 'cli', label: dict.engineSourceCli },
                        { value: 'desktop', label: dict.engineSourceDesktop },
                        { value: 'both', label: dict.engineSourceBoth },
                      ]}
                      value={eng.source}
                      compact={true}
                      ariaLabel={`${dict.engineSourceLabel} · ${eng.displayName}`}
                      keyboardSelects={false}
                      onchange={(v) => onSetEngineSource(eng.id, v)}
                    />
                    {#if engineInUse(eng)}
                      <span class="engine-in-use tnum">{engineInUse(eng)}</span>
                    {/if}
                  </div>
                {/if}
                <div class="drawer-row">
                  <span class="drawer-label">{dict.engineAllowMobile}</span>
                  <Toggle
                    checked={eng.enabled}
                    disabled={!eng.installed && !desktopOnly(eng)}
                    ariaLabel={`${dict.engineAllowMobile} · ${eng.displayName}`}
                    onchange={(next) => onToggleEngine(eng, next)}
                  />
                </div>

                <div class="drawer-path">
                  <label class="path-label" for={`eng-path-${eng.id}`}>{dict.enginePathLabel}</label>
                  <div class="path-controls">
                    <input
                      id={`eng-path-${eng.id}`}
                      type="text"
                      class="text-input mono"
                      placeholder={dict.enginePathPlaceholder}
                      value={pathDrafts[eng.id] ?? eng.manualPath}
                      oninput={(ev) => {
                        pathDrafts = {
                          ...pathDrafts,
                          [eng.id]: (ev.currentTarget as HTMLInputElement).value,
                        };
                      }}
                    />
                    <button
                      type="button"
                      class="btn ghost sm"
                      class:busy={busyAction === `path-${eng.id}`}
                      onclick={() =>
                        onSaveEnginePath(eng.id, pathDrafts[eng.id] ?? eng.manualPath)}
                    >
                      <span>{dict.save}</span>
                      {#if busyAction === `path-${eng.id}`}<span class="btn-spinner" aria-hidden="true"></span>{/if}
                    </button>
                  </div>
                </div>
              </div>
            </div>
          {/if}
        </div>
      {/each}
    </div>
  </section>

  <!-- Recent sessions -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.activeSessionsTitle}</span>
      <div class="filter-pills" role="group" aria-label={dict.activeSessionsTitle}>
        <button
          type="button"
          class="filter-pill press-sm"
          class:active={sessionFilter === 'all'}
          aria-pressed={sessionFilter === 'all'}
          onclick={() => (sessionFilter = 'all')}
        >
          {dict.sessionsAll}
        </button>
        <button
          type="button"
          class="filter-pill press-sm"
          class:active={sessionFilter === 'running'}
          aria-pressed={sessionFilter === 'running'}
          onclick={() => (sessionFilter = 'running')}
        >
          {dict.sessionsRunningOnly}
          {#if snapshot.activeSessionsCount > 0}
            <span class="tnum" in:pop><AnimatedNumber value={snapshot.activeSessionsCount} /></span>
          {/if}
        </button>
      </div>
    </div>

    {#if filteredSessions.length === 0}
      <div class="empty-inline">
        <span class="subtle">
          {sessionFilter === 'running' ? dict.noRunningSessions : dict.noActiveSessions}
        </span>
      </div>
    {:else}
      <div class="group-card">
        {#each filteredSessions as sess (sess.sid)}
          {@const meta = sessionStatusMeta(sess)}
          <div class="session-row" animate:flip={flipParams}>
            <EngineBadge engineId={sess.engineId} size={26} running={sess.status === 'running'} />
            <div class="session-info">
              <div class="session-title truncate">{sessionTitle(sess)}</div>
              <div class="session-sub truncate">
                {[sess.projectName, sess.engineName, sess.lastDeviceName].filter(Boolean).join(' · ')}
              </div>
            </div>
            <span class={`status-badge ${meta.tone}`}>{meta.label}</span>
          </div>
        {/each}
      </div>
    {/if}
  </section>
</div>

<style>
  .hero-card {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    box-shadow: var(--card-shadow);
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .hero-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .hero-status {
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
  }

  .pulse-dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    flex-shrink: 0;
    transition:
      background-color var(--dur-std) var(--ease-std),
      box-shadow var(--dur-std) var(--ease-std);
  }
  .pulse-dot.online {
    background: var(--ok);
    box-shadow: 0 0 0 3px var(--ok-soft);
  }
  .pulse-dot.paused {
    background: var(--dot-idle);
    box-shadow: 0 0 0 3px var(--surface);
  }
  .pulse-dot.err {
    background: var(--err);
    box-shadow: 0 0 0 3px var(--err-soft);
  }

  .hero-status-text {
    min-width: 0;
  }

  .hero-headline {
    font-size: var(--fs-title);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
    line-height: 1.3;
  }

  .hero-sub {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    margin-top: 2px;
  }

  .endpoints-wrap {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    padding-top: 12px;
    border-top: 0.5px solid var(--divider);
  }

  .endpoint-empty {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }

  .endpoint-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    max-width: 100%;
    height: 28px;
    padding: 0 10px;
    border-radius: var(--radius-full);
    background: var(--surface);
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .endpoint-pill:hover {
    background: var(--surface-hover);
    color: var(--text-1);
  }
  .endpoint-pill.copied {
    background: var(--ink);
    color: var(--on-ink);
  }

  .ep-kind {
    font-weight: var(--fw-medium);
    color: var(--text-1);
    white-space: nowrap;
  }
  .endpoint-pill.copied .ep-kind {
    color: inherit;
  }
  .ep-ip {
    font-size: var(--fs-footnote);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .endpoint-more {
    height: 28px;
    padding: 0 10px;
    border-radius: var(--radius-full);
    background: transparent;
    border: 0.5px solid var(--border-strong);
    font-size: var(--fs-footnote);
    color: var(--text-3);
  }
  .endpoint-more:hover {
    color: var(--text-1);
    background: var(--hover-overlay);
  }

  .engine-item {
    position: relative;
  }
  /* Divider lives on the row so each keyed block is one element (needed for animate:flip). */
  .engine-item + .engine-item::before,
  .session-row + .session-row::before {
    content: '';
    position: absolute;
    top: 0;
    left: 12px;
    right: 0;
    height: 0.5px;
    background: var(--divider);
  }

  .engine-row {
    width: 100%;
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 10px 12px;
    text-align: left;
  }
  .engine-row:hover {
    background: var(--hover-overlay);
  }
  .engine-row:active {
    background: var(--pressed-overlay);
    transition-duration: 0ms;
  }

  .engine-info {
    flex: 1;
    min-width: 0;
  }

  .engine-name-row {
    display: flex;
    align-items: center;
    gap: 6px;
    min-width: 0;
  }

  .engine-name {
    min-width: 0;
    font-size: var(--fs-body);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
  }

  .ver-pill {
    font-size: var(--fs-caption);
    color: var(--text-2);
    background: var(--surface);
    padding: 0 6px;
    line-height: 18px;
    border-radius: var(--radius-full);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .state-chip.warn {
    font-size: var(--fs-caption);
    font-weight: var(--fw-medium);
    color: var(--text-2);
    background: var(--surface);
    padding: 0 6px;
    line-height: 18px;
    border-radius: var(--radius-full);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .engine-meta {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    margin-top: 1px;
    display: flex;
    align-items: center;
    gap: 4px;
    min-width: 0;
  }

  .meta-ok {
    color: var(--text-2);
    white-space: nowrap;
  }
  .meta-ver {
    min-width: 0;
  }

  .meta-err {
    color: var(--err);
    font-weight: var(--fw-medium);
  }

  .meta-live {
    color: var(--text-1);
    font-weight: var(--fw-medium);
    display: inline-flex;
    align-items: center;
    gap: 6px;
    white-space: nowrap;
  }

  .mini-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--ink);
  }

  .quota-mini-stack {
    display: flex;
    flex-direction: column;
    gap: 4px;
    width: 112px;
    flex-shrink: 0;
  }

  .quota-mini-row {
    display: grid;
    grid-template-columns: auto 1fr 30px;
    align-items: center;
    gap: 6px;
  }

  .quota-kind {
    font-size: var(--fs-caption);
    color: var(--text-3);
    white-space: nowrap;
  }

  .quota-pct {
    font-size: var(--fs-caption);
    font-weight: var(--fw-medium);
    color: var(--text-2);
    text-align: right;
    font-variant-numeric: tabular-nums;
  }

  .quota-note {
    max-width: 120px;
    font-size: var(--fs-caption);
    color: var(--text-3);
    flex-shrink: 1;
  }
  .quota-note.warn {
    color: var(--text-1);
    font-weight: var(--fw-medium);
  }

  .quota-bar {
    width: 100%;
    height: 4px;
    border-radius: var(--radius-full);
    background: var(--surface-hover);
    overflow: hidden;
  }

  /* scaleX instead of width: GPU-only, real value (no fake floor), grows from 0 once. */
  .quota-fill {
    width: 100%;
    height: 100%;
    transform-origin: left center;
    transition: transform var(--dur-value) var(--ease-std);
    animation: growX var(--dur-grow) var(--ease-out);
  }
  .quota-fill.ok,
  .quota-fill.warn {
    background: var(--ink);
  }
  .quota-fill.err {
    background: var(--err);
  }

  .usage-chip {
    font-size: var(--fs-caption);
    color: var(--text-2);
    background: var(--surface);
    padding: 0 8px;
    line-height: 20px;
    border-radius: var(--radius-full);
    white-space: nowrap;
    font-variant-numeric: tabular-nums;
  }

  .chevron {
    color: var(--text-3);
    display: inline-flex;
    transition:
      transform var(--dur-std) var(--ease-out),
      color var(--dur-instant) var(--ease-out);
  }
  .chevron.rotated {
    transform: rotate(90deg);
    color: var(--text-2);
  }

  .engine-drawer {
    border-top: 0.5px solid var(--divider);
    background: var(--surface);
  }
  .drawer-inner {
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .drawer-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }

  .drawer-label {
    font-size: var(--fs-body);
    color: var(--text-1);
  }

  .drawer-quota {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .drawer-quota-row {
    display: grid;
    grid-template-columns: minmax(0, 1fr) 72px 32px;
    align-items: center;
    gap: 8px;
  }

  .drawer-path {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .engine-in-use {
    font-size: var(--fs-caption);
    color: var(--text-2);
  }

  .path-label {
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }

  .path-controls {
    display: flex;
    gap: 6px;
    align-items: center;
  }
  .path-controls :global(.btn.ghost) {
    background: var(--card-solid);
    border: 0.5px solid var(--border);
  }

  .pi-hint {
    display: flex;
    align-items: flex-start;
    gap: 8px;
    font-size: var(--fs-footnote);
    color: var(--text-2);
    background: var(--card-solid);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-sm);
    padding: 8px 10px;
    line-height: 1.45;
  }

  .filter-pills {
    display: inline-flex;
    gap: 2px;
  }

  /* Neutral selection: text-colour label on an 8% text-colour tint (spec 06 §2.1). */
  .filter-pill {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    min-height: 24px;
    font-size: var(--fs-footnote);
    font-weight: var(--fw-medium);
    padding: 0 10px;
    border-radius: var(--radius-full);
    color: var(--text-3);
    background: transparent;
  }
  .filter-pill:hover {
    background: var(--hover-overlay);
    color: var(--text-1);
  }
  .filter-pill.active {
    background: var(--select-soft);
    color: var(--text-1);
  }

  .empty-inline {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    padding: 20px 16px;
    text-align: center;
    font-size: var(--fs-footnote);
  }

  .session-row {
    position: relative;
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 10px 12px;
  }

  .session-info {
    flex: 1;
    min-width: 0;
  }

  .session-title {
    font-size: var(--fs-body);
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }

  .session-sub {
    font-size: var(--fs-footnote);
    color: var(--text-3);
  }

  .status-badge {
    font-size: var(--fs-caption);
    font-weight: var(--fw-medium);
    line-height: 20px;
    padding: 0 8px;
    white-space: nowrap;
    border-radius: var(--radius-full);
    flex-shrink: 0;
    transition:
      background-color var(--dur-std) var(--ease-std),
      color var(--dur-std) var(--ease-std);
  }
  /* Neutral states; "needs you" is the only inverted (ink) badge. */
  .status-badge.accent {
    background: var(--select-soft);
    color: var(--text-1);
  }
  .status-badge.warn {
    background: var(--ink);
    color: var(--on-ink);
  }
  .status-badge.err {
    background: var(--err-soft);
    color: var(--err);
  }
  .status-badge.muted {
    background: var(--surface);
    color: var(--text-3);
  }
</style>
