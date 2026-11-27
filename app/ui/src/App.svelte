<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import { visualFor } from './lib/engineGlyphs';
  import { detectInitialLocale, getDict, type Locale } from './lib/i18n';
  import { ipc, isTauriEnv, listenEvent } from './lib/ipc';
  import type {
    DeviceRole,
    HubSnapshotDto,
    NormMode,
    PairedDeviceDto,
    QrPairDto,
  } from './lib/types';

  type TabId = 'overview' | 'pair' | 'devices' | 'settings';

  let locale = $state<Locale>(detectInitialLocale());
  let dict = $derived(getDict(locale));
  let snapshot = $state<HubSnapshotDto | null>(null);
  let loadError = $state<string | null>(null);
  let activeTab = $state<TabId>('overview');

  // Onboarding (4 steps when no devices paired)
  let onboardingDismissed = $state(false);
  let onboardingStep = $state(1);

  // Pairing QR state
  let qrData = $state<QrPairDto | null>(null);
  let qrBusy = $state(false);
  let copiedLink = $state(false);
  let nowMs = $state(Date.now());

  // Expandable rows & confirmations
  let expandedEngine = $state<string | null>(null);
  let pathDrafts = $state<Record<string, string>>({});
  let expandedDevice = $state<string | null>(null);
  let deviceNameDrafts = $state<Record<string, string>>({});
  let confirmRemoveDevice = $state<string | null>(null);
  let confirmFullCap = $state(false);
  let selectedTextCandidates = $state<Record<string, number>>({});

  // Folder input & toast feedback
  let manualRootInput = $state('');
  let toastText = $state<string | null>(null);
  let isDark = $state(false);

  let showOnboarding = $derived(
    snapshot !== null && snapshot.devices.length === 0 && !onboardingDismissed,
  );

  function showToast(msg: string) {
    toastText = msg;
    setTimeout(() => {
      if (toastText === msg) {
        toastText = null;
      }
    }, 2200);
  }

  async function refreshSnapshot() {
    if (!isTauriEnv()) {
      loadError = 'Preview mode (Tauri IPC unavailable)';
      return;
    }
    try {
      const next = await ipc.hubSnapshot();
      snapshot = next;
      loadError = null;
      for (const eng of next.engines) {
        if (pathDrafts[eng.id] === undefined) {
          pathDrafts[eng.id] = eng.manualPath;
        }
      }
      for (const dev of next.devices) {
        if (deviceNameDrafts[dev.id] === undefined) {
          deviceNameDrafts[dev.id] = dev.name;
        }
      }
    } catch (e) {
      loadError = e instanceof Error ? e.message : String(e);
    }
  }

  async function generateQr() {
    if (qrBusy) return;
    qrBusy = true;
    try {
      qrData = await ipc.startQrPair();
    } catch (e) {
      showToast(String(e));
    } finally {
      qrBusy = false;
    }
  }

  async function copyPairLink() {
    if (!qrData) return;
    try {
      await navigator.clipboard.writeText(qrData.pairLink);
      copiedLink = true;
      setTimeout(() => {
        copiedLink = false;
      }, 1400);
    } catch {
      showToast(qrData.pairLink);
    }
  }

  function formatSas(sas: string): string {
    const clean = sas.replace(/\s+/g, '');
    if (clean.length === 6) {
      return `${clean.slice(0, 3)} ${clean.slice(3)}`;
    }
    return sas;
  }

  function remainingSecs(expiresAtMs: number): number {
    return Math.max(0, Math.ceil((expiresAtMs - nowMs) / 1000));
  }

  function formatBytes(bytes: number): string {
    if (bytes < 1024) return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  }

  function primaryLanAddress(snap: HubSnapshotDto): string {
    const lan = snap.addresses.find((a) => a.t === 'lan') ?? snap.addresses[0];
    return lan ? `${lan.h}:${snap.port}` : `127.0.0.1:${snap.port}`;
  }

  function engineColor(id: string): string {
    const v = visualFor(id);
    return isDark ? v.dark : v.light;
  }

  async function handleCapClick(cap: NormMode) {
    if (cap === 'full' && snapshot?.globalCap !== 'full') {
      confirmFullCap = true;
      return;
    }
    confirmFullCap = false;
    await ipc.setGlobalCap(cap);
    await refreshSnapshot();
  }

  async function confirmEnableFullCap() {
    confirmFullCap = false;
    await ipc.setGlobalCap('full');
    await refreshSnapshot();
  }

  async function handlePickFolder() {
    try {
      const chosen = await ipc.pickFolderDialog();
      if (chosen) {
        await ipc.addProjectRoot(chosen);
        await refreshSnapshot();
      }
    } catch (e) {
      showToast(String(e));
    }
  }

  async function handleAddManualRoot() {
    const p = manualRootInput.trim();
    if (!p) return;
    try {
      await ipc.addProjectRoot(p);
      manualRootInput = '';
      await refreshSnapshot();
    } catch (e) {
      showToast(String(e));
    }
  }

  async function handleUpdateDevice(dev: PairedDeviceDto, role: DeviceRole, cap: string) {
    const name = deviceNameDrafts[dev.id]?.trim() || dev.name;
    try {
      await ipc.updateDevice(dev.id, name, role, cap === 'global' ? null : cap);
      await refreshSnapshot();
    } catch (e) {
      showToast(String(e));
    }
  }

  async function handleExportDiagnostics() {
    try {
      const res = await ipc.exportDiagnostics();
      showToast(`${dict.diagExported}: ${res.path}`);
    } catch (e) {
      showToast(String(e));
    }
  }

  function switchTab(tab: TabId) {
    activeTab = tab;
    if (tab === 'pair' && (!qrData || remainingSecs(qrData.expiresAtMs) === 0)) {
      void generateQr();
    }
  }

  let unlistenState: (() => void) | null = null;
  let unlistenNav: (() => void) | null = null;
  let clockTimer: number | null = null;

  onMount(() => {
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    isDark = mq.matches;
    const onTheme = (ev: MediaQueryListEvent) => {
      isDark = ev.matches;
    };
    mq.addEventListener('change', onTheme);

    void refreshSnapshot();
    void listenEvent('hub-state-changed', () => {
      void refreshSnapshot();
    }).then((fn) => {
      unlistenState = fn;
    });
    void listenEvent<string>('hub-navigate-tab', (tab) => {
      onboardingDismissed = true;
      if (tab === 'pair' || tab === 'overview' || tab === 'devices' || tab === 'settings') {
        switchTab(tab);
      }
    }).then((fn) => {
      unlistenNav = fn;
    });

    clockTimer = window.setInterval(() => {
      nowMs = Date.now();
    }, 500);

    return () => {
      mq.removeEventListener('change', onTheme);
    };
  });

  onDestroy(() => {
    unlistenState?.();
    unlistenNav?.();
    if (clockTimer !== null) {
      clearInterval(clockTimer);
    }
  });
</script>

<div class="shell">
  <!-- Header -->
  <header class="topbar">
    <div class="brand">
      <div class="title-row">
        <span class="app-title">{dict.appName}</span>
        {#if snapshot?.devEchoEnabled}
          <span class="dev-pill">DEV</span>
        {/if}
      </div>
      {#if snapshot}
        <p class="subline tnum">
          <span
            class="status-dot"
            class:paused={snapshot.paused}
            class:online={!snapshot.paused && snapshot.activeConnections > 0}
          ></span>
          {#if snapshot.paused}
            {dict.statusPaused}
          {:else if snapshot.activeConnections > 0}
            {snapshot.activeConnections} {dict.statusConnected} · {primaryLanAddress(snapshot)}
          {:else}
            {dict.statusNoDevices} · {primaryLanAddress(snapshot)}
          {/if}
        </p>
      {:else if loadError}
        <p class="subline">{loadError}</p>
      {/if}
    </div>
    <button
      class="icon-btn"
      title={snapshot?.paused ? dict.resumeHub : dict.pauseHub}
      onclick={() => snapshot && ipc.setPaused(!snapshot.paused).then(refreshSnapshot)}
    >
      {#if snapshot?.paused}
        ▶
      {:else}
        ❚❚
      {/if}
    </button>
  </header>

  <!-- Priority Live Alert Cards (SAS Pairing + TextHelper Binding) -->
  {#if snapshot?.pendingSas}
    {@const sas = snapshot.pendingSas}
    {@const rem = remainingSecs(sas.expiresAtMs)}
    <section class="alert-card">
      <div class="alert-head">
        <span class="pulse-dot"></span>
        <span class="alert-title">{dict.pendingSasTitle}</span>
        <span class="tnum muted">{rem}s</span>
      </div>
      <div class="alert-device">{sas.deviceName}</div>
      {#if sas.sas}
        <div class="sas-code mono tnum">{formatSas(sas.sas)}</div>
        <p class="alert-desc">{dict.pendingSasDesc}</p>
      {:else}
        <p class="alert-desc">{dict.pendingSasWaiting}</p>
      {/if}
      <div class="progress-track">
        <div class="progress-fill" style="width: {Math.min(100, (rem / 120) * 100)}%"></div>
      </div>
      <div class="btn-row">
        <button class="btn secondary" onclick={() => ipc.denySasPair(sas.pairId).then(refreshSnapshot)}>
          {dict.deny}
        </button>
        <button
          class="btn primary"
          disabled={!sas.sas}
          onclick={() => ipc.approveSasPair(sas.pairId).then(refreshSnapshot)}
        >
          {dict.allowPair}
        </button>
      </div>
    </section>
  {/if}

  {#if snapshot && snapshot.pendingTextBindings.length > 0}
    {#each snapshot.pendingTextBindings as tb (tb.bindingId)}
      {@const rem = remainingSecs(tb.expiresAt)}
      <section class="alert-card">
        <div class="alert-head">
          <span class="pulse-dot"></span>
          <span class="alert-title">{dict.pendingTextTitle}</span>
          <span class="tnum muted">{rem}s</span>
        </div>
        <div class="alert-device tnum">
          {tb.deviceName} · {tb.frameWidth}×{tb.frameHeight}
        </div>
        <p class="alert-desc">{dict.pendingTextDesc}</p>
        {#if tb.candidates.length > 1}
          <select
            class="field-input"
            value={selectedTextCandidates[tb.bindingId] ?? 0}
            onchange={(e) => {
              selectedTextCandidates[tb.bindingId] = Number(
                (e.currentTarget as HTMLSelectElement).value,
              );
            }}
          >
            {#each tb.candidates as c, idx}
              <option value={idx}>{c.label}</option>
            {/each}
          </select>
        {:else if tb.candidates.length === 1}
          <div class="candidate-pill">{tb.candidates[0].label}</div>
        {/if}
        <div class="btn-row">
          <button
            class="btn secondary"
            onclick={() => ipc.denyTextBinding(tb.bindingId).then(refreshSnapshot)}
          >
            {dict.deny}
          </button>
          <button
            class="btn primary"
            onclick={() =>
              ipc
                .approveTextBinding(tb.bindingId, selectedTextCandidates[tb.bindingId] ?? 0)
                .then(refreshSnapshot)}
          >
            {dict.allow}
          </button>
        </div>
      </section>
    {/each}
  {/if}

  <!-- Main Content Area: Either 4-Step First-Run Onboarding OR 4-Tab Dashboard -->
  {#if showOnboarding && snapshot}
    <main class="content onboarding">
      <div class="onb-progress">
        {#each [1, 2, 3, 4] as step}
          <span class="onb-dot" class:active={onboardingStep >= step}></span>
        {/each}
        <button class="link-btn" onclick={() => (onboardingDismissed = true)}>
          {dict.onbSkip}
        </button>
      </div>

      {#if onboardingStep === 1}
        <div class="card onb-card">
          <h2>{dict.onb1Title}</h2>
          <p class="muted-body">{dict.onb1Body}</p>
          <div class="kv-pill tnum">
            <span>{dict.statusListening}</span>
            <span class="mono">{primaryLanAddress(snapshot)}</span>
          </div>
        </div>
      {:else if onboardingStep === 2}
        <div class="card onb-card">
          <h2>{dict.onb2Title}</h2>
          <p class="muted-body">{dict.onb2Body}</p>
          <div class="stack-sm">
            {#each snapshot.engines as eng (eng.id)}
              <div class="row-line">
                <span class="glyph" style="color: {engineColor(eng.id)}; background: color-mix(in srgb, {engineColor(eng.id)} 13%, var(--card))">
                  {#if visualFor(eng.id).kind === 'text'}
                    <span class="glyph-txt mono">{visualFor(eng.id).text}</span>
                  {:else}
                    <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
                      {#if visualFor(eng.id).circle}
                        <circle cx={visualFor(eng.id).circle!.cx} cy={visualFor(eng.id).circle!.cy} r={visualFor(eng.id).circle!.r} fill="currentColor" stroke="none" />
                      {/if}
                      {#each visualFor(eng.id).paths ?? [] as d}
                        <path {d} />
                      {/each}
                    </svg>
                  {/if}
                </span>
                <span class="row-main">{eng.displayName}</span>
                <span class="tnum muted">{eng.installed ? (eng.version ?? dict.engineReady) : dict.engineMissing}</span>
              </div>
            {/each}
          </div>
        </div>
      {:else if onboardingStep === 3}
        <div class="card onb-card">
          <h2>{dict.onb3Title}</h2>
          <p class="muted-body">{dict.onb3Body}</p>
          <button class="btn secondary full" onclick={handlePickFolder}>{dict.addFolder}</button>
          <div class="inline-add">
            <input
              class="field-input"
              placeholder={dict.addPathPlaceholder}
              bind:value={manualRootInput}
              onkeydown={(e) => e.key === 'Enter' && handleAddManualRoot()}
            />
            <button class="btn secondary" onclick={handleAddManualRoot}>{dict.add}</button>
          </div>
          <div class="stack-xs">
            {#each snapshot.roots as r}
              <div class="root-row">
                <span class="mono truncate">{r}</span>
                <button class="mini-btn" onclick={() => ipc.removeProjectRoot(r).then(refreshSnapshot)}>×</button>
              </div>
            {/each}
          </div>
        </div>
      {:else}
        <div class="card onb-card center">
          <h2>{dict.onb4Title}</h2>
          <p class="muted-body">{dict.onb4Body}</p>
          {#if qrData && remainingSecs(qrData.expiresAtMs) > 0}
            <div class="qr-box">
              {@html qrData.svgQr}
            </div>
            <div class="tnum muted">{remainingSecs(qrData.expiresAtMs)}s</div>
            <div class="btn-row">
              <button class="btn secondary" onclick={copyPairLink}>
                {copiedLink ? dict.copied : dict.copyLink}
              </button>
              <button class="btn secondary" onclick={generateQr}>{dict.qrRefresh}</button>
            </div>
          {:else}
            <button class="btn primary" onclick={generateQr}>{dict.qrRefresh}</button>
          {/if}
        </div>
      {/if}

      <div class="btn-row onb-nav">
        {#if onboardingStep > 1}
          <button class="btn secondary" onclick={() => (onboardingStep -= 1)}>{dict.onbBack}</button>
        {/if}
        {#if onboardingStep < 4}
          <button
            class="btn primary"
            onclick={() => {
              onboardingStep += 1;
              if (onboardingStep === 4 && !qrData) void generateQr();
            }}
          >
            {dict.onbNext}
          </button>
        {:else}
          <button class="btn primary" onclick={() => (onboardingDismissed = true)}>
            {dict.onbDone}
          </button>
        {/if}
      </div>
    </main>
  {:else if snapshot}
    <!-- Segmented Tabs -->
    <nav class="tabs">
      {#each [['overview', dict.tabOverview], ['pair', dict.tabPair], ['devices', dict.tabDevices], ['settings', dict.tabSettings]] as [id, label]}
        <button
          class="tab-btn"
          class:active={activeTab === id}
          onclick={() => switchTab(id as TabId)}
        >
          {label}
          {#if id === 'devices' && snapshot.devices.length > 0}
            <span class="tab-count tnum">{snapshot.devices.length}</span>
          {/if}
        </button>
      {/each}
    </nav>

    <main class="content">
      {#if activeTab === 'overview'}
        <div class="section-head">
          <span>{dict.enginesTitle}</span>
          <button class="link-btn" onclick={() => ipc.refreshEngines().then(refreshSnapshot)}>
            {dict.rescan}
          </button>
        </div>

        <div class="card list-card">
          {#each snapshot.engines as eng (eng.id)}
            {@const col = engineColor(eng.id)}
            {@const vis = visualFor(eng.id)}
            <div class="engine-block">
              <div class="engine-row">
                <button
                  class="engine-main"
                  onclick={() => (expandedEngine = expandedEngine === eng.id ? null : eng.id)}
                >
                  <span class="glyph" style="color: {col}; background: color-mix(in srgb, {col} 13%, var(--card))">
                    {#if vis.kind === 'text'}
                      <span class="glyph-txt mono">{vis.text}</span>
                    {:else}
                      <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
                        {#if vis.circle}
                          <circle cx={vis.circle.cx} cy={vis.circle.cy} r={vis.circle.r} fill="currentColor" stroke="none" />
                        {/if}
                        {#each vis.paths ?? [] as d}
                          <path {d} />
                        {/each}
                      </svg>
                    {/if}
                  </span>
                  <div class="engine-info">
                    <div class="engine-title-line">
                      <span class="engine-name">{eng.displayName}</span>
                      {#if eng.version}
                        <span class="ver tnum">{eng.version}</span>
                      {/if}
                    </div>
                    <div class="engine-sub tnum">
                      {#if !eng.installed}
                        {dict.engineMissing}
                      {:else if eng.runningSessions > 0}
                        <span style="color: {col}">{eng.runningSessions} {dict.engineRunning}</span>
                      {:else if eng.untested}
                        {dict.engineUntested}
                      {:else}
                        {dict.engineReady}
                      {/if}
                    </div>
                  </div>
                </button>

                {#if eng.quota && eng.quota.windows.length > 0}
                  <div class="quota-bars" title={eng.quota.plan ?? ''}>
                    {#each eng.quota.windows.slice(0, 2) as w}
                      <div class="q-track">
                        <div
                          class="q-fill"
                          style="width: {Math.min(100, Math.max(2, w.usedPercent))}%; background: {w.usedPercent >= 80 ? 'var(--warning)' : col}"
                        ></div>
                      </div>
                    {/each}
                  </div>
                {:else if eng.quota?.usage}
                  <span class="tnum usage-pill">{eng.quota.usage.tokensToday} tok</span>
                {/if}

                <label class="switch" aria-label={dict.engineAllowMobile}>
                  <input
                    type="checkbox"
                    checked={eng.enabled}
                    disabled={!eng.installed}
                    onchange={(e) =>
                      ipc
                        .setEngineEnabled(eng.id, (e.currentTarget as HTMLInputElement).checked)
                        .then(refreshSnapshot)}
                  />
                  <span class="slider"></span>
                </label>
              </div>

              {#if expandedEngine === eng.id}
                <div class="expand-body">
                  <div class="field-label">{dict.enginePathLabel}</div>
                  <div class="inline-add">
                    <input
                      class="field-input mono"
                      placeholder={eng.executable ?? dict.enginePathPlaceholder}
                      value={pathDrafts[eng.id] ?? ''}
                      oninput={(e) => (pathDrafts[eng.id] = (e.currentTarget as HTMLInputElement).value)}
                    />
                    <button
                      class="btn secondary"
                      onclick={() =>
                        ipc.setEnginePath(eng.id, pathDrafts[eng.id] ?? '').then(refreshSnapshot)}
                    >
                      {dict.save}
                    </button>
                  </div>
                </div>
              {/if}
            </div>
          {/each}
        </div>

        <div class="section-head">
          <span>{dict.activeSessionsTitle}</span>
          <span class="tnum muted">{snapshot.activeSessionsCount}</span>
        </div>
        <div class="card list-card">
          {#if snapshot.recentSessions.length === 0}
            <div class="empty-line">{dict.noActiveSessions}</div>
          {:else}
            {#each snapshot.recentSessions as s (s.sid)}
              <div class="session-row">
                <span class="s-dot" style="background: {engineColor(s.engineId)}"></span>
                <div class="s-meta">
                  <div class="truncate s-title">{s.title}</div>
                  <div class="s-sub">{s.engineName} · {s.projectName}</div>
                </div>
                <span class="pill">{s.status}</span>
              </div>
            {/each}
          {/if}
        </div>

        <button class="btn primary full" onclick={() => switchTab('pair')}>{dict.pairCta}</button>
      {:else if activeTab === 'pair'}
        <div class="card pair-card center">
          <h3 class="card-h3">{dict.qrTitle}</h3>
          <p class="muted-body">{dict.qrHint}</p>
          {#if qrData}
            {@const rem = remainingSecs(qrData.expiresAtMs)}
            <div class="qr-box" class:expired={rem === 0}>
              {@html qrData.svgQr}
            </div>
            <div class="progress-track">
              <div class="progress-fill" style="width: {Math.min(100, (rem / 120) * 100)}%"></div>
            </div>
            <div class="tnum muted">{rem > 0 ? `${rem}s` : dict.qrExpired}</div>
            <div class="btn-row">
              <button class="btn secondary" onclick={copyPairLink} disabled={rem === 0}>
                {copiedLink ? dict.copied : dict.copyLink}
              </button>
              <button class="btn primary" onclick={generateQr} disabled={qrBusy}>
                {dict.qrRefresh}
              </button>
            </div>
          {:else}
            <button class="btn primary" onclick={generateQr} disabled={qrBusy}>
              {dict.qrRefresh}
            </button>
          {/if}
          <p class="footnote">{dict.lanNote}</p>
        </div>
      {:else if activeTab === 'devices'}
        {#if snapshot.devices.length === 0}
          <div class="card empty-card">
            <p class="muted-body">{dict.devicesEmpty}</p>
            <button class="btn primary" onclick={() => switchTab('pair')}>{dict.pairCta}</button>
          </div>
        {:else}
          <div class="card list-card">
            {#each snapshot.devices as dev (dev.id)}
              {@const devBindings = snapshot.texthelper.approvedBindings.filter(
                (b) => b.deviceId === dev.id,
              )}
              <div class="engine-block">
                <button
                  class="device-row"
                  onclick={() => (expandedDevice = expandedDevice === dev.id ? null : dev.id)}
                >
                  <span class="status-dot" class:online={dev.online}></span>
                  <div class="engine-info">
                    <div class="engine-name">{dev.name}</div>
                    <div class="engine-sub">
                      {dev.online ? dict.deviceOnline : dict.deviceOffline} ·
                      {dev.role === 'operator' ? dict.roleOperator : dict.roleViewer}
                    </div>
                  </div>
                  <span class="chev">{expandedDevice === dev.id ? '▾' : '▸'}</span>
                </button>

                {#if expandedDevice === dev.id}
                  <div class="expand-body stack-sm">
                    <div class="inline-add">
                      <input
                        class="field-input"
                        value={deviceNameDrafts[dev.id] ?? dev.name}
                        oninput={(e) =>
                          (deviceNameDrafts[dev.id] = (e.currentTarget as HTMLInputElement).value)}
                      />
                      <button
                        class="btn secondary"
                        onclick={() =>
                          handleUpdateDevice(dev, dev.role, dev.cap ?? 'global')}
                      >
                        {dict.save}
                      </button>
                    </div>

                    <div class="two-col">
                      <div>
                        <div class="field-label">{dict.roleLabel}</div>
                        <select
                          class="field-input"
                          value={dev.role}
                          onchange={(e) =>
                            handleUpdateDevice(
                              dev,
                              (e.currentTarget as HTMLSelectElement).value as DeviceRole,
                              dev.cap ?? 'global',
                            )}
                        >
                          <option value="operator">{dict.roleOperator}</option>
                          <option value="viewer">{dict.roleViewer}</option>
                        </select>
                      </div>
                      <div>
                        <div class="field-label">{dict.globalCapTitle}</div>
                        <select
                          class="field-input"
                          value={dev.cap ?? 'global'}
                          onchange={(e) =>
                            handleUpdateDevice(
                              dev,
                              dev.role,
                              (e.currentTarget as HTMLSelectElement).value,
                            )}
                        >
                          <option value="global">{dict.capFollowGlobal}</option>
                          <option value="read_only">{dict.capReadOnly}</option>
                          <option value="ask">{dict.capAsk}</option>
                          <option value="auto_edit">{dict.capAutoEdit}</option>
                          <option value="full">{dict.capFull}</option>
                        </select>
                      </div>
                    </div>

                    {#if devBindings.length > 0}
                      <div class="field-label">{dict.deviceTextBindings}</div>
                      {#each devBindings as b (b.id)}
                        <div class="root-row">
                          <span class="tnum truncate">{b.protocol} · {b.frameWidth}×{b.frameHeight}</span>
                          <button
                            class="link-btn danger-txt"
                            onclick={() => ipc.revokeTextBinding(b.id).then(refreshSnapshot)}
                          >
                            {dict.revoke}
                          </button>
                        </div>
                      {/each}
                    {/if}

                    {#if confirmRemoveDevice === dev.id}
                      <div class="btn-row">
                        <button class="btn secondary" onclick={() => (confirmRemoveDevice = null)}>
                          {dict.cancel}
                        </button>
                        <button
                          class="btn danger"
                          onclick={() =>
                            ipc.revokeDevice(dev.id).then(() => {
                              confirmRemoveDevice = null;
                              void refreshSnapshot();
                            })}
                        >
                          {dict.deviceRemoveConfirm}
                        </button>
                      </div>
                    {:else}
                      <button
                        class="btn secondary danger-txt"
                        onclick={() => (confirmRemoveDevice = dev.id)}
                      >
                        {dict.deviceRemove}
                      </button>
                    {/if}
                  </div>
                {/if}
              </div>
            {/each}
          </div>
        {/if}
      {:else if activeTab === 'settings'}
        <!-- Global Cap 4-Segment Control -->
        <div class="section-head"><span>{dict.globalCapTitle}</span></div>
        <div class="card pad-card">
          <div class="segmented">
            {#each [['read_only', dict.capReadOnly], ['ask', dict.capAsk], ['auto_edit', dict.capAutoEdit], ['full', dict.capFull]] as [capVal, capLabel]}
              <button
                class="seg-btn"
                class:active={snapshot.globalCap === capVal}
                onclick={() => handleCapClick(capVal as NormMode)}
              >
                {capLabel}
              </button>
            {/each}
          </div>
          {#if confirmFullCap}
            <div class="warn-box">
              <p>{dict.capFullWarn}</p>
              <div class="btn-row">
                <button class="btn secondary" onclick={() => (confirmFullCap = false)}>
                  {dict.cancel}
                </button>
                <button class="btn danger" onclick={confirmEnableFullCap}>{dict.confirm}</button>
              </div>
            </div>
          {/if}
        </div>

        <!-- Project Roots -->
        <div class="section-head">
          <span>{dict.rootsTitle}</span>
          <button class="link-btn" onclick={handlePickFolder}>{dict.addFolder}</button>
        </div>
        <div class="card pad-card stack-sm">
          {#if snapshot.roots.length === 0}
            <div class="muted">{dict.rootsEmpty}</div>
          {:else}
            {#each snapshot.roots as r}
              <div class="root-row">
                <span class="mono truncate">{r}</span>
                <button class="mini-btn" onclick={() => ipc.removeProjectRoot(r).then(refreshSnapshot)}>×</button>
              </div>
            {/each}
          {/if}
          <div class="inline-add">
            <input
              class="field-input mono"
              placeholder={dict.addPathPlaceholder}
              bind:value={manualRootInput}
              onkeydown={(e) => e.key === 'Enter' && handleAddManualRoot()}
            />
            <button class="btn secondary" onclick={handleAddManualRoot}>{dict.add}</button>
          </div>
        </div>

        <!-- TextHelper Module & Accessibility Permission -->
        <div class="section-head"><span>{dict.textHelperTitle}</span></div>
        <div class="card pad-card stack-sm">
          <div class="toggle-row">
            <div>
              <div class="engine-name">{dict.textHelperTitle}</div>
              <div class="engine-sub">{dict.textHelperDesc}</div>
            </div>
            <label class="switch">
              <input
                type="checkbox"
                checked={snapshot.texthelper.enabled}
                onchange={(e) =>
                  ipc
                    .setTexthelperEnabled((e.currentTarget as HTMLInputElement).checked)
                    .then(refreshSnapshot)}
              />
              <span class="slider"></span>
            </label>
          </div>

          <div class="ax-row">
            <span
              class="perm-pill"
              class:ok={snapshot.texthelper.permission === 'granted'}
              class:warn={snapshot.texthelper.permission === 'denied'}
            >
              {#if snapshot.texthelper.permission === 'granted'}
                {dict.permGranted}
              {:else if snapshot.texthelper.permission === 'denied'}
                {dict.permDenied}
              {:else}
                {dict.permUnsupported}
              {/if}
            </span>
            {#if snapshot.texthelper.permission === 'denied'}
              <button class="link-btn" onclick={() => ipc.openAccessibilitySettings()}>
                {dict.openAxSettings}
              </button>
            {/if}
          </div>
        </div>

        <!-- Discovery Pairing & Queue Mode -->
        <div class="card pad-card stack-sm">
          <div class="toggle-row">
            <span class="engine-name">{dict.discoveryTitle}</span>
            <label class="switch">
              <input
                type="checkbox"
                checked={snapshot.discoveryPairing}
                onchange={(e) =>
                  ipc
                    .setDiscoveryPairing((e.currentTarget as HTMLInputElement).checked)
                    .then(refreshSnapshot)}
              />
              <span class="slider"></span>
            </label>
          </div>

          <div class="field-label">{dict.queueModeTitle}</div>
          <div class="segmented two">
            <button
              class="seg-btn"
              class:active={snapshot.queueMode === 'hub'}
              onclick={() => ipc.setQueueMode('hub').then(refreshSnapshot)}
            >
              {dict.queueHub}
            </button>
            <button
              class="seg-btn"
              class:active={snapshot.queueMode === 'native'}
              onclick={() => ipc.setQueueMode('native').then(refreshSnapshot)}
            >
              {dict.queueNative}
            </button>
          </div>
        </div>

        <!-- Storage, Diagnostics & Controls -->
        <div class="section-head"><span>{dict.storageTitle}</span></div>
        <div class="card pad-card stack-sm">
          <div class="kv-pill tnum">
            <span>DB + Blobs</span>
            <span>{formatBytes(snapshot.storage.dbBytes + snapshot.storage.blobsBytes)}</span>
          </div>
          <div class="btn-row">
            <button class="btn secondary" onclick={handleExportDiagnostics}>
              {dict.exportDiag}
            </button>
            <button class="btn secondary danger-txt" onclick={() => ipc.quitApp()}>
              {dict.quit}
            </button>
          </div>
        </div>
      {/if}
    </main>
  {/if}

  {#if toastText}
    <div class="toast">{toastText}</div>
  {/if}

  <!-- Footer -->
  <footer class="footer">
    <span class="tnum muted">v{snapshot?.version ?? '0.1.0'} · p{snapshot?.protocol ?? 2}</span>
    <button
      class="lang-btn"
      onclick={() => (locale = locale === 'zh-CN' ? 'en-US' : 'zh-CN')}
    >
      {locale === 'zh-CN' ? 'EN' : '中'}
    </button>
  </footer>
</div>

<style>
  .shell {
    display: flex;
    flex-direction: column;
    width: 372px;
    height: 560px;
    background: var(--bg);
    position: relative;
  }

  .topbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 12px 14px 8px;
    border-bottom: 1px solid var(--divider);
    flex-shrink: 0;
  }

  .title-row {
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .app-title {
    font-size: 14px;
    font-weight: 600;
    letter-spacing: -0.01em;
  }

  .dev-pill {
    font-size: 10px;
    font-weight: 600;
    padding: 1px 5px;
    border-radius: 999px;
    background: var(--surface);
    color: var(--text2);
    border: 1px solid var(--hairline);
  }

  .subline {
    margin: 2px 0 0;
    font-size: 11px;
    color: var(--text2);
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .status-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: var(--text3);
    display: inline-block;
    flex-shrink: 0;
  }
  .status-dot.online {
    background: var(--success);
  }
  .status-dot.paused {
    background: var(--warning);
  }

  .icon-btn {
    width: 28px;
    height: 28px;
    border-radius: 8px;
    border: 1px solid var(--hairline);
    background: var(--card);
    color: var(--text2);
    cursor: pointer;
    font-size: 11px;
    transition: background 80ms ease;
  }
  .icon-btn:hover {
    background: var(--hover);
    color: var(--text);
  }

  /* Priority live confirmation cards */
  .alert-card {
    margin: 10px 12px 0;
    padding: 12px;
    border-radius: 12px;
    background: var(--card);
    border: 1px solid color-mix(in srgb, var(--warning) 55%, var(--hairline));
    flex-shrink: 0;
  }
  .alert-head {
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 12px;
    font-weight: 600;
  }
  .alert-title {
    flex: 1;
    color: var(--warning);
  }
  .pulse-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: var(--warning);
    animation: pulse 1.6s ease-in-out infinite;
  }
  @keyframes pulse {
    0%,
    100% {
      opacity: 1;
      transform: scale(1);
    }
    50% {
      opacity: 0.35;
      transform: scale(0.75);
    }
  }
  .alert-device {
    margin-top: 4px;
    font-weight: 600;
    font-size: 13px;
  }
  .sas-code {
    font-size: 28px;
    font-weight: 700;
    letter-spacing: 0.08em;
    text-align: center;
    padding: 8px 0 4px;
  }
  .alert-desc {
    margin: 2px 0 8px;
    font-size: 11.5px;
    color: var(--text2);
  }
  .candidate-pill {
    font-size: 11.5px;
    padding: 5px 8px;
    border-radius: 8px;
    background: var(--surface);
    color: var(--text2);
    margin-bottom: 8px;
  }

  .progress-track {
    width: 100%;
    height: 3px;
    border-radius: 99px;
    background: var(--surface);
    overflow: hidden;
    margin: 6px 0 10px;
  }
  .progress-fill {
    height: 100%;
    background: var(--text);
    transition: width 300ms ease;
  }

  /* Tabs */
  .tabs {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 2px;
    margin: 8px 12px 0;
    padding: 3px;
    background: var(--surface);
    border-radius: 10px;
    flex-shrink: 0;
  }
  .tab-btn {
    border: none;
    background: transparent;
    color: var(--text2);
    font-size: 12px;
    font-weight: 500;
    padding: 5px 4px;
    border-radius: 7px;
    cursor: pointer;
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 4px;
    transition: background 150ms ease, color 150ms ease;
  }
  .tab-btn.active {
    background: var(--card);
    color: var(--text);
    font-weight: 600;
  }
  .tab-count {
    font-size: 10px;
    padding: 0 5px;
    border-radius: 99px;
    background: var(--surface);
    color: var(--text2);
  }

  .content {
    flex: 1;
    overflow-y: auto;
    padding: 10px 12px 12px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 11.5px;
    font-weight: 600;
    color: var(--text2);
    padding: 2px 2px 0;
  }

  .card {
    background: var(--card);
    border: 1px solid var(--hairline);
    border-radius: 12px;
  }
  .list-card {
    overflow: hidden;
  }
  .pad-card {
    padding: 11px 12px;
  }
  .pair-card,
  .empty-card,
  .onb-card {
    padding: 16px 14px;
  }
  .center {
    text-align: center;
  }
  .card-h3,
  .onb-card h2 {
    margin: 0 0 6px;
    font-size: 15px;
    font-weight: 600;
  }
  .muted {
    color: var(--text2);
    font-size: 11.5px;
  }
  .muted-body {
    margin: 0 0 12px;
    font-size: 12px;
    color: var(--text2);
    line-height: 1.5;
  }
  .footnote {
    margin: 10px 0 0;
    font-size: 11px;
    color: var(--text3);
  }

  .engine-block + .engine-block {
    border-top: 1px solid var(--divider);
  }
  .engine-row,
  .device-row,
  .session-row {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 9px 11px;
    width: 100%;
    background: transparent;
    border: none;
    text-align: left;
  }
  .device-row {
    cursor: pointer;
  }
  .device-row:hover {
    background: var(--hover);
  }
  .engine-main {
    display: flex;
    align-items: center;
    gap: 9px;
    flex: 1;
    min-width: 0;
    background: transparent;
    border: none;
    padding: 0;
    text-align: left;
    cursor: pointer;
  }

  .glyph {
    width: 26px;
    height: 26px;
    border-radius: 7px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .glyph-txt {
    font-size: 12px;
    font-weight: 700;
    line-height: 1;
  }

  .engine-info {
    flex: 1;
    min-width: 0;
  }
  .engine-title-line {
    display: flex;
    align-items: baseline;
    gap: 6px;
  }
  .engine-name {
    font-size: 13px;
    font-weight: 600;
  }
  .ver {
    font-size: 11px;
    color: var(--text3);
  }
  .engine-sub {
    font-size: 11px;
    color: var(--text2);
  }

  .quota-bars {
    width: 46px;
    display: flex;
    flex-direction: column;
    gap: 3px;
  }
  .q-track {
    width: 100%;
    height: 3px;
    border-radius: 99px;
    background: var(--surface);
    overflow: hidden;
  }
  .q-fill {
    height: 100%;
    border-radius: 99px;
    transition: width 300ms ease;
  }
  .usage-pill {
    font-size: 10.5px;
    color: var(--text2);
  }

  .expand-body {
    padding: 8px 11px 11px;
    background: color-mix(in srgb, var(--surface) 45%, var(--card));
    border-top: 1px solid var(--divider);
  }

  .switch {
    position: relative;
    display: inline-block;
    width: 32px;
    height: 18px;
    flex-shrink: 0;
  }
  .switch input {
    opacity: 0;
    width: 0;
    height: 0;
  }
  .slider {
    position: absolute;
    inset: 0;
    background: var(--surface);
    border: 1px solid var(--hairline);
    border-radius: 999px;
    cursor: pointer;
    transition: background 180ms ease;
  }
  .slider::before {
    content: '';
    position: absolute;
    width: 14px;
    height: 14px;
    left: 1px;
    top: 1px;
    border-radius: 50%;
    background: var(--card);
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.2);
    transition: transform 180ms ease;
  }
  .switch input:checked + .slider {
    background: var(--text);
    border-color: var(--text);
  }
  .switch input:checked + .slider::before {
    transform: translateX(14px);
    background: var(--bg);
  }
  .switch input:disabled + .slider {
    opacity: 0.4;
    cursor: default;
  }

  .s-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    flex-shrink: 0;
  }
  .s-meta {
    flex: 1;
    min-width: 0;
  }
  .s-title {
    font-size: 12.5px;
    font-weight: 500;
  }
  .s-sub {
    font-size: 11px;
    color: var(--text2);
  }
  .pill {
    font-size: 10.5px;
    padding: 2px 7px;
    border-radius: 999px;
    background: var(--surface);
    color: var(--text2);
  }
  .empty-line {
    padding: 12px;
    text-align: center;
    font-size: 12px;
    color: var(--text3);
  }

  .qr-box {
    width: 176px;
    height: 176px;
    margin: 6px auto 10px;
    padding: 8px;
    border-radius: 12px;
    background: #ffffff;
    border: 1px solid var(--hairline);
  }
  .qr-box.expired {
    opacity: 0.3;
  }
  .qr-box :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
  }

  .btn-row {
    display: flex;
    gap: 8px;
    margin-top: 8px;
  }
  .btn {
    flex: 1;
    border: 1px solid var(--hairline);
    border-radius: 9px;
    padding: 7px 10px;
    font-size: 12.5px;
    font-weight: 600;
    cursor: pointer;
    transition: background 80ms ease, opacity 120ms ease;
  }
  .btn.full {
    width: 100%;
    flex: none;
  }
  .btn.primary {
    background: var(--text);
    color: var(--bg);
    border-color: var(--text);
  }
  .btn.primary:hover {
    opacity: 0.88;
  }
  .btn.secondary {
    background: var(--card);
    color: var(--text);
  }
  .btn.secondary:hover {
    background: var(--hover);
  }
  .btn.danger {
    background: var(--danger);
    color: #ffffff;
    border-color: var(--danger);
  }
  .btn:disabled {
    opacity: 0.4;
    cursor: default;
  }
  .danger-txt {
    color: var(--danger) !important;
  }

  .link-btn {
    border: none;
    background: transparent;
    color: var(--primary);
    font-size: 11.5px;
    font-weight: 500;
    cursor: pointer;
    padding: 0;
  }
  .mini-btn {
    border: none;
    background: transparent;
    color: var(--text2);
    cursor: pointer;
    font-size: 14px;
    padding: 0 4px;
  }

  .segmented {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 2px;
    padding: 3px;
    border-radius: 9px;
    background: var(--surface);
  }
  .segmented.two {
    grid-template-columns: repeat(2, 1fr);
  }
  .seg-btn {
    border: none;
    background: transparent;
    color: var(--text2);
    font-size: 11.5px;
    font-weight: 500;
    padding: 5px 2px;
    border-radius: 7px;
    cursor: pointer;
  }
  .seg-btn.active {
    background: var(--text);
    color: var(--bg);
    font-weight: 600;
  }

  .warn-box {
    margin-top: 8px;
    padding: 9px;
    border-radius: 9px;
    background: var(--warning-soft);
    font-size: 11.5px;
  }
  .warn-box p {
    margin: 0;
  }

  .stack-sm {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .stack-xs {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .inline-add {
    display: flex;
    gap: 6px;
  }
  .field-label {
    font-size: 11px;
    color: var(--text2);
    margin-bottom: 4px;
  }
  .field-input {
    flex: 1;
    min-width: 0;
    width: 100%;
    padding: 6px 8px;
    border-radius: 8px;
    border: 1px solid var(--hairline);
    background: var(--bg);
    font-size: 12px;
  }
  .two-col {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px;
  }
  .root-row,
  .toggle-row,
  .ax-row,
  .row-line,
  .kv-pill {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .kv-pill {
    padding: 6px 9px;
    border-radius: 8px;
    background: var(--surface);
    font-size: 11.5px;
  }
  .row-main {
    flex: 1;
    font-weight: 500;
  }
  .truncate {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .chev {
    color: var(--text3);
    font-size: 11px;
  }

  .perm-pill {
    font-size: 11px;
    font-weight: 500;
    padding: 2px 8px;
    border-radius: 999px;
    background: var(--surface);
    color: var(--text2);
  }
  .perm-pill.ok {
    background: var(--success-soft);
    color: var(--success);
  }
  .perm-pill.warn {
    background: var(--warning-soft);
    color: var(--warning);
  }

  .onboarding {
    justify-content: space-between;
  }
  .onb-progress {
    display: flex;
    align-items: center;
    gap: 6px;
    padding: 2px 2px;
  }
  .onb-dot {
    width: 18px;
    height: 3px;
    border-radius: 99px;
    background: var(--surface);
  }
  .onb-dot.active {
    background: var(--text);
  }
  .onb-progress .link-btn {
    margin-left: auto;
  }
  .onb-nav {
    margin-top: auto;
  }

  .toast {
    position: absolute;
    left: 12px;
    right: 12px;
    bottom: 36px;
    padding: 7px 10px;
    border-radius: 9px;
    background: var(--text);
    color: var(--bg);
    font-size: 11.5px;
    text-align: center;
    word-break: break-all;
  }

  .footer {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 7px 14px;
    border-top: 1px solid var(--divider);
    flex-shrink: 0;
  }
  .lang-btn {
    border: 1px solid var(--hairline);
    background: var(--card);
    color: var(--text2);
    border-radius: 6px;
    padding: 2px 7px;
    font-size: 11px;
    cursor: pointer;
  }
  .lang-btn:hover {
    color: var(--text);
    background: var(--hover);
  }
</style>
