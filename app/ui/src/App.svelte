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
    HubSnapshotDto,
    NormMode,
    PairedDeviceDto,
    QrPairDto,
    QueueMode,
  } from './lib/types';

  type TabId = 'overview' | 'pair' | 'devices' | 'settings';

  let locale = $state<Locale>(detectInitialLocale());
  let dict = $derived(getDict(locale));
  let activeTab = $state<TabId>('overview');

  let snapshot = $state<HubSnapshotDto | null>(null);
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

  let showOnboarding = $derived(
    snapshot !== null &&
      !onboardingDismissed &&
      snapshot.devices.length === 0 &&
      snapshot.roots.length === 0,
  );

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
    }, 2200);
  }

  async function refreshSnapshot() {
    if (!isTauriEnv()) return;
    try {
      snapshot = await ipc.hubSnapshot();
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
    onboardingDismissed = true;
    try {
      localStorage.setItem('rdhub_onb_done', '1');
    } catch {
      /* ignore */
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
  {:else if showOnboarding}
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
          onExportDiag={() =>
            runAction('diag', async () => {
              const res = await ipc.exportDiagnostics();
              diagExportedPath = res.path;
            })}
          onToggleLocale={() => {
            locale = locale === 'zh-CN' ? 'en-US' : 'zh-CN';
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
