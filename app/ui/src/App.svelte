<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import DevicesTab from './components/DevicesTab.svelte';
  import Icon from './components/Icons.svelte';
  import LiveAlerts from './components/LiveAlerts.svelte';
  import OnboardingFlow from './components/OnboardingFlow.svelte';
  import OverviewTab from './components/OverviewTab.svelte';
  import PairTab from './components/PairTab.svelte';
  import SegmentedControl from './components/SegmentedControl.svelte';
  import SettingsTab from './components/SettingsTab.svelte';
  import { detectInitialLocale, getDict, type Locale } from './lib/i18n';
  import { ipc, isTauriEnv, listenEvent } from './lib/ipc';
  import type {
    DeviceRole,
    EngineRowDto,
    FirewallStatusDto,
    HubSnapshotDto,
    NormMode,
    PairedDeviceDto,
    QrPairDto,
    QueueMode,
    StorageStatsDto,
  } from './lib/types';

  type TabId = 'overview' | 'pair' | 'devices' | 'settings';

  let locale = $state<Locale>(detectInitialLocale());
  let dict = $derived(getDict(locale));
  let activeTab = $state<TabId>('overview');

  let snapshot = $state<HubSnapshotDto | null>(null);
  let storageStats = $state<StorageStatsDto | null>(null);
  let firewallStatus = $state<FirewallStatusDto | null>(null);
  let qrPair = $state<QrPairDto | null>(null);
  let errorToast = $state<string | null>(null);
  let infoToast = $state<string | null>(null);
  let copiedLink = $state(false);
  let diagExportedPath = $state<string | null>(null);
  let busyAction = $state<string | null>(null);
  let nowMs = $state<number>(Date.now());
  let onboardingDismissed = $state<boolean>(
    typeof localStorage !== 'undefined' && localStorage.getItem('rdhub_onb_done') === '1',
  );
  // Explicit onboarding state initialized once from first snapshot so adding a root
  // on Step 3 NEVER unmounts OnboardingFlow before Step 4 pairing (P1-20).
  let onboardingActive = $state<boolean>(false);
  let onboardingInitialized = false;

  let navOptions = $derived([
    { value: 'overview', label: dict.tabOverview },
    { value: 'pair', label: dict.tabPair },
    {
      value: 'devices',
      label: dict.tabDevices,
      badge: snapshot ? snapshot.devices.length : 0,
    },
    { value: 'settings', label: dict.tabSettings },
  ]);

  let unlistenState: (() => void) | null = null;
  let unlistenNav: (() => void) | null = null;
  let tickTimer: ReturnType<typeof setInterval> | null = null;
  let toastTimer: ReturnType<typeof setTimeout> | null = null;

  function applyConfigLocale(lang: string) {
    if (lang === 'zh-CN') locale = 'zh-CN';
    else if (lang === 'en') locale = 'en-US';
    else locale = detectInitialLocale();
  }

  function showError(err: unknown) {
    const msg = err instanceof Error ? err.message : String(err);
    errorToast = msg;
    setTimeout(() => {
      if (errorToast === msg) errorToast = null;
    }, 4500);
  }

  function showInfo(msg: string) {
    infoToast = msg;
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      infoToast = null;
    }, 2400);
  }

  async function refreshSnapshot() {
    if (!isTauriEnv()) return;
    try {
      const snap = await ipc.hubSnapshot();
      snapshot = snap;
      applyConfigLocale(snap.language);
      if (!onboardingInitialized) {
        onboardingInitialized = true;
        // Align first-run condition with Rust: devices.length === 0 || roots.length === 0 (P1-20).
        if (!onboardingDismissed && (snap.devices.length === 0 || snap.roots.length === 0)) {
          onboardingActive = true;
        }
      }
    } catch (e) {
      showError(e);
    }
  }

  async function loadStorageStats() {
    if (!isTauriEnv()) return;
    try {
      storageStats = await ipc.hubStorageStats();
    } catch (e) {
      showError(e);
    }
  }

  async function generateQr() {
    busyAction = 'qr';
    try {
      qrPair = await ipc.startQrPair();
    } catch (e) {
      showError(e);
    } finally {
      busyAction = null;
    }
  }

  async function copyPairLink() {
    if (!qrPair) return;
    try {
      await navigator.clipboard.writeText(qrPair.pairLink);
      copiedLink = true;
      setTimeout(() => {
        copiedLink = false;
      }, 1800);
    } catch (e) {
      showError(e);
    }
  }

  function switchTab(next: TabId) {
    activeTab = next;
    if (next === 'pair' && (!qrPair || qrPair.expiresAtMs <= Date.now() + 10_000)) {
      void generateQr();
    }
    if (next === 'settings') {
      void loadStorageStats();
    }
  }

  async function runAction(key: string, fn: () => Promise<void>) {
    busyAction = key;
    try {
      await fn();
      await refreshSnapshot();
    } catch (e) {
      showError(e);
    } finally {
      busyAction = null;
    }
  }

  function finishOnboarding() {
    onboardingActive = false;
    onboardingDismissed = true;
    try {
      localStorage.setItem('rdhub_onb_done', '1');
    } catch {
      /* ignore */
    }
  }

  function handleWindowKeydown(e: KeyboardEvent) {
    if (e.key === 'Escape') {
      const target = e.target as HTMLElement | null;
      if (target && (target.tagName === 'INPUT' || target.tagName === 'SELECT')) {
        target.blur();
        return;
      }
      if (isTauriEnv()) {
        void ipc.hidePopover();
      }
    }
  }

  onMount(async () => {
    await refreshSnapshot();
    unlistenState = await listenEvent('hub-state-changed', () => {
      void refreshSnapshot();
    });
    unlistenNav = await listenEvent<string>('hub-navigate-tab', (tab) => {
      if (tab === 'overview' || tab === 'pair' || tab === 'devices' || tab === 'settings') {
        finishOnboarding();
        switchTab(tab);
      }
    });
    tickTimer = setInterval(() => {
      nowMs = Date.now();
    }, 1000);
  });

  onDestroy(() => {
    unlistenState?.();
    unlistenNav?.();
    if (tickTimer) clearInterval(tickTimer);
    if (toastTimer) clearTimeout(toastTimer);
  });
</script>

<svelte:window onkeydown={handleWindowKeydown} />

<main class="shell">
  <!-- Subtle Top Drag / Title Header -->
  <header class="topbar" data-tauri-drag-region>
    <div class="brand" data-tauri-drag-region>
      <div class="brand-mark mono">&gt;_</div>
      <div class="brand-meta">
        <div class="brand-title">{dict.appName}</div>
        {#if snapshot}
          <div class="brand-sub truncate">{snapshot.hostName}</div>
        {/if}
      </div>
    </div>

    {#if snapshot}
      <div class="top-actions">
        <button
          type="button"
          class="icon-btn"
          class:paused-btn={snapshot.paused}
          title={snapshot.paused ? dict.resumeHub : dict.pauseHub}
          onclick={() => runAction('pause', () => ipc.setPaused(!snapshot!.paused))}
        >
          <Icon name={snapshot.paused ? 'play' : 'pause'} size={13} />
        </button>
      </div>
    {/if}
  </header>

  {#if !snapshot}
    <div class="loading-state">
      <div class="loading-mark mono">&gt;_</div>
      <span class="subtle">{dict.loading}</span>
    </div>
  {:else if onboardingActive}
    <OnboardingFlow
      {dict}
      {snapshot}
      {qrPair}
      {copiedLink}
      onPickFolder={() =>
        runAction('pick-folder', async () => {
          const picked = await ipc.pickFolderDialog();
          if (picked) await ipc.addProjectRoot(picked);
        })}
      onAddRoot={(p) =>
        runAction('add-root', async () => {
          await ipc.addProjectRoot(p);
        })}
      onRemoveRoot={(p) =>
        runAction('rm-root', async () => {
          await ipc.removeProjectRoot(p);
        })}
      onRefreshQr={() => void generateQr()}
      onCopyLink={() => void copyPairLink()}
      onComplete={finishOnboarding}
    />
  {:else}
    <!-- Segmented Navigation Bar -->
    <nav class="nav-wrap">
      <SegmentedControl
        options={navOptions}
        value={activeTab}
        onchange={(val) => switchTab(val as TabId)}
      />
    </nav>

    <!-- Scrollable Popover Body -->
    <div class="content">
      {#if !snapshot.listening}
        <div class="banner err" role="alert">
          <Icon name="alert" size={14} />
          <div class="banner-body">
            <div class="banner-title">{dict.statusListenError}</div>
            {#if snapshot.serverError}
              <div class="banner-sub mono">{snapshot.serverError}</div>
            {/if}
          </div>
        </div>
      {/if}

      {#if snapshot.updateInfo?.updateAvailable && snapshot.updateInfo.latestVersion}
        <div class="banner info">
          <Icon name="download" size={14} />
          <div class="banner-body">
            <div class="banner-title">
              {dict.updateAvailable} · v{snapshot.updateInfo.latestVersion}
            </div>
            {#if snapshot.updateInfo.activeSessionsWarning}
              <div class="banner-sub">{dict.updateActiveWarn}</div>
            {/if}
          </div>
        </div>
      {/if}

      <LiveAlerts
        {dict}
        pendingSas={snapshot.pendingSas}
        pendingTextBindings={snapshot.pendingTextBindings}
        {nowMs}
        onApproveSas={(pairId) => runAction('sas-ok', () => ipc.approveSasPair(pairId))}
        onDenySas={(pairId) => runAction('sas-deny', () => ipc.denySasPair(pairId))}
        onApproveTextBinding={(bindingId, idx) =>
          runAction('th-ok', () => ipc.approveTextBinding(bindingId, idx))}
        onDenyTextBinding={(bindingId) =>
          runAction('th-deny', async () => {
            await ipc.denyTextBinding(bindingId);
          })}
      />

      {#if activeTab === 'overview'}
        <OverviewTab
          {dict}
          {snapshot}
          {busyAction}
          onRescanEngines={() => runAction('rescan', () => ipc.refreshEngines())}
          onToggleEngine={(eng: EngineRowDto, enabled: boolean) =>
            runAction(`eng-${eng.id}`, () => ipc.setEngineEnabled(eng.id, enabled))}
          onSaveEnginePath={(id: string, path: string) =>
            runAction(`path-${id}`, () => ipc.setEnginePath(id, path))}
          onGoPair={() => switchTab('pair')}
          onNotify={showInfo}
        />
      {:else if activeTab === 'pair'}
        <PairTab
          {dict}
          {snapshot}
          {qrPair}
          {nowMs}
          {busyAction}
          onRefreshQr={() => void generateQr()}
          onCopyLink={() => void copyPairLink()}
          {copiedLink}
        />
      {:else if activeTab === 'devices'}
        <DevicesTab
          {dict}
          {snapshot}
          {nowMs}
          onUpdateDevice={(dev: PairedDeviceDto, role: DeviceRole, cap: string) =>
            runAction(`dev-${dev.id}`, () =>
              ipc.updateDevice(dev.id, null, role, cap === 'global' ? null : cap),
            )}
          onRevokeDevice={(id: string) =>
            runAction(`rm-${id}`, async () => {
              await ipc.revokeDevice(id);
            })}
          onRevokeBinding={(bindingId: string) =>
            runAction(`rb-${bindingId}`, async () => {
              await ipc.revokeTextBinding(bindingId);
            })}
          onGoPair={() => switchTab('pair')}
        />
      {:else}
        <SettingsTab
          {dict}
          {locale}
          {snapshot}
          storage={storageStats}
          {firewallStatus}
          {busyAction}
          {diagExportedPath}
          onSetGlobalCap={(cap: NormMode) => runAction('cap', () => ipc.setGlobalCap(cap))}
          onPickFolder={() =>
            runAction('pick-folder', async () => {
              const picked = await ipc.pickFolderDialog();
              if (picked) await ipc.addProjectRoot(picked);
            })}
          onAddManualRoot={(path: string) =>
            runAction('add-root', async () => {
              await ipc.addProjectRoot(path);
            })}
          onRemoveRoot={(path: string) =>
            runAction('rm-root', async () => {
              await ipc.removeProjectRoot(path);
            })}
          onToggleTextHelper={(enabled: boolean) =>
            runAction('th', () => ipc.setTexthelperEnabled(enabled))}
          onOpenAxSettings={() => void ipc.openAccessibilitySettings().catch(showError)}
          onToggleDiscovery={(enabled: boolean) =>
            runAction('disc', () => ipc.setDiscoveryPairing(enabled))}
          onSetQueueMode={(mode: QueueMode) => runAction('queue', () => ipc.setQueueMode(mode))}
          onToggleAutostart={(enabled: boolean) =>
            runAction('autostart', async () => {
              await ipc.setAutostartEnabled(enabled);
            })}
          onSavePort={(port: number) =>
            runAction('port', async () => {
              await ipc.setHubPort(port);
              showInfo(dict.portRestartNote);
            })}
          onSaveWorktreeDir={(dir: string) =>
            runAction('wtdir', async () => {
              await ipc.setWorktreeDir(dir);
            })}
          onSetLogLevel={(lvl: string) => runAction('loglvl', () => ipc.setLogLevel(lvl))}
          onClearCache={() =>
            runAction('cache', async () => {
              const res = await ipc.clearHubCache();
              storageStats = res.storage;
              showInfo(`${dict.cacheCleared} (${res.removedBlobs} blobs)`);
            })}
          onCheckFirewall={() =>
            runAction('fw', async () => {
              firewallStatus = await ipc.checkFirewallStatus();
            })}
          onCheckUpdates={() =>
            runAction('upd', async () => {
              const info = await ipc.checkForUpdates();
              if (!info.updateAvailable && !info.error) {
                showInfo(dict.upToDate);
              } else if (info.error) {
                showError(info.error);
              }
            })}
          onExportDiag={() =>
            runAction('diag', async () => {
              const res = await ipc.exportDiagnostics();
              diagExportedPath = res.path;
            })}
          onToggleLocale={() => {
            const nextLang = locale === 'zh-CN' ? 'en' : 'zh-CN';
            void runAction('lang', () => ipc.setLanguage(nextLang));
          }}
          onTogglePause={() => runAction('pause', () => ipc.setPaused(!snapshot!.paused))}
          onQuit={() => void ipc.quitApp()}
        />
      {/if}
    </div>
  {/if}

  {#if errorToast}
    <div class="floating-toast err" role="alert">
      <Icon name="alert" size={13} />
      <span class="truncate">{errorToast}</span>
    </div>
  {:else if infoToast}
    <div class="floating-toast ok" role="status">
      <Icon name="check" size={13} />
      <span class="truncate">{infoToast}</span>
    </div>
  {/if}
</main>

<style>
  .topbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 12px 14px 8px;
    gap: 10px;
    flex-shrink: 0;
  }

  .brand {
    display: flex;
    align-items: center;
    gap: 9px;
    min-width: 0;
  }

  .brand-mark {
    width: 28px;
    height: 28px;
    border-radius: 8px;
    background: var(--primary-bg);
    color: var(--primary-fg);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: 12px;
    font-weight: 700;
    letter-spacing: -0.05em;
    flex-shrink: 0;
    box-shadow: 0 1px 3px rgba(0, 0, 0, 0.14);
  }

  .brand-meta {
    min-width: 0;
  }

  .brand-title {
    font-size: 13.5px;
    font-weight: 650;
    letter-spacing: -0.01em;
    line-height: 1.2;
    color: var(--text-1);
  }

  .brand-sub {
    font-size: 11px;
    color: var(--text-3);
    line-height: 1.25;
  }

  .top-actions {
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .paused-btn {
    background: var(--warn-soft);
    color: var(--warn);
  }

  .nav-wrap {
    padding: 2px 14px 8px;
    border-bottom: 0.5px solid var(--divider);
    flex-shrink: 0;
  }

  .banner {
    display: flex;
    align-items: flex-start;
    gap: 8px;
    padding: 9px 11px;
    border-radius: var(--radius-md);
    font-size: 11.5px;
  }
  .banner.err {
    background: var(--err-soft);
    color: var(--err);
    border: 0.5px solid color-mix(in srgb, var(--err) 30%, transparent);
  }
  .banner.info {
    background: var(--accent-soft);
    color: var(--accent);
    border: 0.5px solid var(--accent-border);
  }
  .banner-body {
    flex: 1;
    min-width: 0;
  }
  .banner-title {
    font-weight: 600;
    line-height: 1.3;
  }
  .banner-sub {
    font-size: 10.5px;
    opacity: 0.9;
    margin-top: 2px;
    word-break: break-word;
  }

  .loading-state {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 10px;
    font-size: 12px;
  }

  .loading-mark {
    width: 40px;
    height: 40px;
    border-radius: 11px;
    background: var(--surface);
    color: var(--text-2);
    display: flex;
    align-items: center;
    justify-content: center;
    font-size: 15px;
    font-weight: 700;
    animation: pulseDot 1.6s ease-in-out infinite;
  }

  .floating-toast {
    position: absolute;
    left: 14px;
    right: 14px;
    bottom: 12px;
    display: flex;
    align-items: center;
    gap: 7px;
    padding: 8px 11px;
    border-radius: 10px;
    font-size: 11.5px;
    font-weight: 500;
    box-shadow: 0 6px 20px rgba(0, 0, 0, 0.16);
    animation: cardReveal 180ms var(--ease-spring);
    z-index: 20;
  }
  .floating-toast.err {
    background: var(--err);
    color: #ffffff;
  }
  .floating-toast.ok {
    background: var(--primary-bg);
    color: var(--primary-fg);
  }
</style>
