<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import type { ActiveSessionDto, EngineRowDto, HubSnapshotDto, PairAddress } from '../lib/types';
  import EngineBadge from './EngineBadge.svelte';
  import Icon from './Icons.svelte';
  import Toggle from './Toggle.svelte';

  let {
    dict,
    snapshot,
    busyAction,
    onRescanEngines,
    onToggleEngine,
    onSaveEnginePath,
    onGoPair,
    onNotify,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    busyAction: string | null;
    onRescanEngines: () => void;
    onToggleEngine: (engine: EngineRowDto, enabled: boolean) => void;
    onSaveEnginePath: (engineId: string, path: string) => void;
    onGoPair: () => void;
    onNotify: (msg: string) => void;
  } = $props();

  let expandedEngine = $state<string | null>(null);
  let pathDrafts = $state<Record<string, string>>({});
  let copiedEndpoint = $state<string | null>(null);
  let showAllAddresses = $state(false);
  let sessionFilter = $state<'all' | 'running'>('all');

  let filteredSessions = $derived(
    sessionFilter === 'running'
      ? snapshot.recentSessions.filter(
          (s) =>
            s.status === 'running' ||
            s.status === 'awaiting_approval' ||
            s.status === 'awaiting_input',
        )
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
    snapshot.engines.filter((e) => e.installed && e.enabled).length,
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
      /* clipboard unavailable */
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
  <!-- Hero Status + Network Endpoints Card -->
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
              {snapshot.activeConnections} {dict.statusDevicesSuffix}
            {:else}
              {dict.statusOnline} · {dict.statusNoDevices}
            {/if}
          </div>
          <div class="hero-sub mono">
            {dict.statusListening} :{snapshot.port} · {readyEnginesCount}/{snapshot.engines.length} {dict.enginesReadyCount}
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
            class="endpoint-pill"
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
            class="endpoint-more mono"
            onclick={() => (showAllAddresses = !showAllAddresses)}
          >
            {showAllAddresses ? '−' : `+${secondaryAddresses.length} IPv6`}
          </button>
        {/if}
      {/if}
    </div>
  </section>

  <!-- Local Coding AIs -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.enginesTitle}</span>
      <button
        type="button"
        class="link-action"
        disabled={busyAction === 'rescan'}
        onclick={onRescanEngines}
      >
        <Icon name="refresh" size={11.5} className={busyAction === 'rescan' ? 'spin' : ''} />
        {dict.rescan}
      </button>
    </div>

    <div class="group-card">
      {#each sortedEngines as eng, idx (eng.id)}
        {@const open = expandedEngine === eng.id}
        {#if idx > 0}
          <div class="group-divider"></div>
        {/if}
        <div class="engine-item" class:open>
          <button
            type="button"
            class="engine-row"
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
                <span class="engine-name">{eng.displayName}</span>
                {#if eng.version}
                  <span class="ver-pill mono">{eng.version}</span>
                {/if}
                {#if eng.untested}
                  <span class="state-chip warn">{dict.engineUntested}</span>
                {/if}
              </div>

              <div class="engine-meta">
                {#if !eng.installed}
                  <span class="subtle">{dict.engineMissing}</span>
                {:else if !eng.enabled}
                  <span class="subtle">{dict.engineDisabled}</span>
                {:else if eng.runningSessions > 0}
                  <span class="meta-live">
                    <span class="mini-dot"></span>
                    {eng.runningSessions} {dict.engineRunning}
                  </span>
                {:else}
                  <span class="meta-ok">{dict.engineReady}</span>
                {/if}
              </div>
            </div>

            {#if eng.quota && eng.quota.windows.length > 0}
              <div class="quota-mini-stack">
                {#each eng.quota.windows.slice(0, 2) as w (w.kind + (w.label ?? ''))}
                  <div class="quota-mini-row">
                    <span class="quota-kind">
                      {w.kind === '5h' ? dict.fiveHours : w.kind === 'week' ? dict.week : (w.label ?? w.kind)}
                    </span>
                    <div class="quota-bar">
                      <div
                        class={`quota-fill ${barTone(w.usedPercent)}`}
                        style={`width: ${Math.min(100, Math.max(4, w.usedPercent))}%`}
                      ></div>
                    </div>
                    <span class="quota-pct mono">{Math.round(w.usedPercent)}%</span>
                  </div>
                {/each}
              </div>
            {:else if eng.quota?.usage}
              <span class="usage-chip mono">
                {formatTokens(eng.quota.usage.tokensToday)}
              </span>
            {/if}

            <span class="chevron" class:rotated={open}>
              <Icon name="chevron-right" size={13} />
            </span>
          </button>

          {#if open}
            <div class="engine-drawer">
              {#if eng.id === 'pi'}
                <div class="pi-hint">
                  <Icon name="shield" size={12} />
                  <span>{dict.piNativeHint}</span>
                </div>
              {/if}
              <div class="drawer-row">
                <span class="drawer-label">{dict.engineAllowMobile}</span>
                <Toggle
                  checked={eng.enabled}
                  disabled={!eng.installed}
                  ariaLabel={eng.displayName}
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
                    onclick={() =>
                      onSaveEnginePath(eng.id, pathDrafts[eng.id] ?? eng.manualPath)}
                  >
                    {dict.save}
                  </button>
                </div>
              </div>
            </div>
          {/if}
        </div>
      {/each}
    </div>
  </section>

  <!-- Recent Sessions -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.activeSessionsTitle}</span>
      <div class="filter-pills">
        <button
          type="button"
          class="filter-pill"
          class:active={sessionFilter === 'all'}
          onclick={() => (sessionFilter = 'all')}
        >
          {dict.sessionsAll}
        </button>
        <button
          type="button"
          class="filter-pill"
          class:active={sessionFilter === 'running'}
          onclick={() => (sessionFilter = 'running')}
        >
          {dict.sessionsRunningOnly}
          {#if snapshot.activeSessionsCount > 0}
            <span class="mono">({snapshot.activeSessionsCount})</span>
          {/if}
        </button>
      </div>
    </div>

    {#if filteredSessions.length === 0}
      <div class="empty-inline">
        <span class="subtle">{dict.noActiveSessions}</span>
      </div>
    {:else}
      <div class="group-card">
        {#each filteredSessions as sess, idx (sess.sid)}
          {@const meta = sessionStatusMeta(sess)}
          {#if idx > 0}
            <div class="group-divider"></div>
          {/if}
          <div class="session-row">
            <EngineBadge engineId={sess.engineId} size={26} running={sess.status === 'running'} />
            <div class="session-info">
              <div class="session-title truncate">{sessionTitle(sess)}</div>
              <div class="session-sub truncate">
                {sess.projectName} · {sess.engineName}{#if sess.lastDeviceName} · {sess.lastDeviceName}{/if}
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
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 10px;
    box-shadow: 0 1px 3px rgba(0, 0, 0, 0.03);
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
    gap: 9px;
    min-width: 0;
  }

  .pulse-dot {
    width: 9px;
    height: 9px;
    border-radius: 50%;
    flex-shrink: 0;
  }
  .pulse-dot.online {
    background: var(--ok);
    box-shadow: 0 0 0 3px var(--ok-soft);
  }
  .pulse-dot.paused {
    background: var(--warn);
    box-shadow: 0 0 0 3px var(--warn-soft);
  }
  .pulse-dot.err {
    background: var(--err);
    box-shadow: 0 0 0 3px var(--err-soft);
  }

  .hero-status-text {
    min-width: 0;
  }

  .hero-headline {
    font-size: 13px;
    font-weight: 600;
    color: var(--text-1);
    line-height: 1.25;
  }

  .hero-sub {
    font-size: 11px;
    color: var(--text-3);
    margin-top: 1px;
  }

  .endpoints-wrap {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    padding-top: 8px;
    border-top: 0.5px solid var(--divider);
  }

  .endpoint-empty {
    font-size: 11px;
    color: var(--text-3);
  }

  .endpoint-pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    height: 24px;
    padding: 0 8px;
    border-radius: 7px;
    background: var(--surface);
    border: 0.5px solid var(--border);
    font-size: 11px;
    color: var(--text-2);
  }
  .endpoint-pill:hover {
    background: var(--surface-hover);
    color: var(--text-1);
  }
  .endpoint-pill.mesh {
    background: var(--accent-soft);
    border-color: var(--accent-border);
    color: var(--accent);
  }
  .endpoint-pill.copied {
    background: var(--ok-soft);
    border-color: color-mix(in srgb, var(--ok) 35%, transparent);
    color: var(--ok);
  }

  .ep-kind {
    font-weight: 600;
    font-size: 10.5px;
  }
  .ep-ip {
    font-size: 11px;
    opacity: 0.92;
  }

  .endpoint-more {
    height: 24px;
    padding: 0 7px;
    border-radius: 7px;
    background: transparent;
    border: 0.5px dashed var(--border-strong);
    font-size: 10.5px;
    color: var(--text-3);
  }
  .endpoint-more:hover {
    color: var(--text-1);
    background: var(--surface);
  }

  .link-action {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    font-size: 11px;
    font-weight: 500;
    color: var(--accent);
    padding: 2px 5px;
    border-radius: 6px;
  }
  .link-action:hover:not(:disabled) {
    background: var(--accent-soft);
  }

  .engine-row {
    width: 100%;
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 9px 11px;
    text-align: left;
  }
  .engine-row:hover {
    background: var(--surface);
  }
  .engine-row:active {
    transform: none;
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
    font-size: 12.5px;
    font-weight: 600;
    color: var(--text-1);
  }

  .ver-pill {
    font-size: 10px;
    color: var(--text-3);
    background: var(--surface);
    padding: 1px 5px;
    border-radius: 5px;
  }

  .state-chip.warn {
    font-size: 10px;
    font-weight: 500;
    color: var(--warn);
    background: var(--warn-soft);
    padding: 1px 5px;
    border-radius: 5px;
  }

  .engine-meta {
    font-size: 11px;
    margin-top: 1px;
    display: flex;
    align-items: center;
    gap: 4px;
  }

  .meta-ok {
    color: var(--ok);
    font-weight: 500;
  }

  .meta-live {
    color: var(--accent);
    font-weight: 600;
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }

  .mini-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--accent);
    animation: pulseDot 1.6s ease-in-out infinite;
  }

  .quota-mini-stack {
    display: flex;
    flex-direction: column;
    gap: 3px;
    width: 92px;
    flex-shrink: 0;
  }

  .quota-mini-row {
    display: grid;
    grid-template-columns: 24px 1fr 26px;
    align-items: center;
    gap: 4px;
  }

  .quota-kind {
    font-size: 9.5px;
    color: var(--text-3);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .quota-pct {
    font-size: 9.5px;
    font-weight: 600;
    color: var(--text-2);
    text-align: right;
  }

  .pi-hint {
    display: flex;
    align-items: flex-start;
    gap: 6px;
    font-size: 11px;
    color: var(--text-2);
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-sm);
    padding: 7px 8px;
    line-height: 1.4;
  }

  .filter-pills {
    display: inline-flex;
    gap: 4px;
  }

  .filter-pill {
    font-size: 10.5px;
    font-weight: 500;
    padding: 2px 7px;
    border-radius: 99px;
    color: var(--text-3);
    background: transparent;
  }
  .filter-pill:hover {
    background: var(--surface);
    color: var(--text-1);
  }
  .filter-pill.active {
    background: var(--accent-soft);
    color: var(--accent);
    font-weight: 600;
  }

  .quota-bar {
    width: 100%;
    height: 4px;
    border-radius: 99px;
    background: var(--surface-hover);
    overflow: hidden;
  }

  .quota-fill {
    height: 100%;
    border-radius: 99px;
    transition: width 300ms var(--ease-spring);
  }
  .quota-fill.ok {
    background: var(--ok);
  }
  .quota-fill.warn {
    background: var(--warn);
  }
  .quota-fill.err {
    background: var(--err);
  }

  .usage-chip {
    font-size: 10.5px;
    color: var(--text-2);
    background: var(--surface);
    padding: 2px 6px;
    border-radius: 6px;
  }

  .chevron {
    color: var(--text-3);
    display: inline-flex;
    transition: transform 200ms var(--ease-spring);
  }
  .chevron.rotated {
    transform: rotate(90deg);
    color: var(--text-2);
  }

  .engine-drawer {
    padding: 9px 12px 11px;
    border-top: 0.5px solid var(--divider);
    background: var(--surface);
    display: flex;
    flex-direction: column;
    gap: 9px;
    animation: cardReveal 170ms var(--ease-spring);
  }

  .drawer-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }

  .drawer-label {
    font-size: 12px;
    color: var(--text-1);
    font-weight: 500;
  }

  .drawer-path {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .path-label {
    font-size: 11px;
    color: var(--text-2);
  }

  .path-controls {
    display: flex;
    gap: 6px;
    align-items: center;
  }

  .count-pill {
    font-size: 10.5px;
    font-weight: 600;
    color: var(--text-3);
  }

  .empty-inline {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    padding: 14px;
    text-align: center;
    font-size: 12px;
  }

  .session-row {
    display: flex;
    align-items: center;
    gap: 9px;
    padding: 8px 11px;
  }

  .session-info {
    flex: 1;
    min-width: 0;
  }

  .session-title {
    font-size: 12px;
    font-weight: 500;
    color: var(--text-1);
  }

  .session-sub {
    font-size: 10.5px;
    color: var(--text-3);
  }

  .status-badge {
    font-size: 10.5px;
    font-weight: 600;
    padding: 2px 7px;
    border-radius: 99px;
    flex-shrink: 0;
  }
  .status-badge.accent {
    background: var(--accent-soft);
    color: var(--accent);
  }
  .status-badge.warn {
    background: var(--warn-soft);
    color: var(--warn);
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
