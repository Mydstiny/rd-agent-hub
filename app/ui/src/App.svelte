<script lang="ts">
  import { onDestroy, onMount, tick } from 'svelte';
  import AccessGuide from './components/AccessGuide.svelte';
  import DevicesTab from './components/DevicesTab.svelte';
  import Icon from './components/Icons.svelte';
  import LiveAlerts from './components/LiveAlerts.svelte';
  import OnboardingFlow from './components/OnboardingFlow.svelte';
  import OverviewTab from './components/OverviewTab.svelte';
  import PairTab from './components/PairTab.svelte';
  import SegmentedControl from './components/SegmentedControl.svelte';
  import SettingsTab from './components/SettingsTab.svelte';
  import { describeError, type UiError } from './lib/errors';
  import { detectInitialLocale, fmt, getDict, type Locale } from './lib/i18n';
  import { ipc, isTauriEnv, listenEvent } from './lib/ipc';
  import { DUR, EASE_CSS, expand, fall, reducedMotion, rise } from './lib/motion';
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
  interface Toast {
    id: number;
    kind: 'err' | 'ok';
    text: string;
    detail?: string;
  }

  const RETRY_MAX_SECS = 30;

  let locale = $state<Locale>(detectInitialLocale());
  let dict = $derived(getDict(locale));
  /** Tab selected in the segmented control (moves immediately). */
  let activeTab = $state<TabId>('overview');
  /** Tab whose pane is rendered; lags `activeTab` by the old pane's 100ms fade-out. */
  let shownTab = $state<TabId>('overview');
  let paneLeaving = $state(false);
  /** +1 when the newly selected tab is to the right of the shown one, -1 to the left. */
  let paneDir = $state<1 | -1>(1);
  const TAB_ORDER: TabId[] = ['overview', 'pair', 'devices', 'settings'];

  let snapshot = $state<HubSnapshotDto | null>(null);
  let loadError = $state<UiError | null>(null);
  let retryAt = $state(0);
  let retrying = $state(false);
  let storageStats = $state<StorageStatsDto | null>(null);
  let firewallStatus = $state<FirewallStatusDto | null>(null);
  let qrPair = $state<QrPairDto | null>(null);
  let toast = $state<Toast | null>(null);
  let copiedLink = $state(false);
  let diagExportedPath = $state<string | null>(null);
  let busyAction = $state<string | null>(null);
  let nowMs = $state<number>(Date.now());
  /** The Accessibility guide covers the popover until the permission is there or the user puts it off. */
  let accessGuide = $state(false);
  let onboardingDismissed = $state<boolean>(
    typeof localStorage !== 'undefined' && localStorage.getItem('rdhub_onb_done') === '1',
  );
  // Explicit onboarding state initialized once from first snapshot so adding a root
  // on Step 3 NEVER unmounts OnboardingFlow before Step 4 pairing (P1-20).
  let onboardingActive = $state<boolean>(false);
  let onboardingInitialized = false;

  let stageEl = $state<HTMLElement | null>(null);
  let contentEl = $state<HTMLElement | null>(null);

  let retryInSecs = $derived(Math.max(0, Math.ceil((retryAt - nowMs) / 1000)));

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
  let unlistenGuide: (() => void) | null = null;
  let unlistenShown: (() => void) | null = null;
  let unlistenHiding: (() => void) | null = null;
  let unlistenSnapshot: (() => void) | null = null;
  let tickTimer: ReturnType<typeof setInterval> | null = null;
  let toastTimer: ReturnType<typeof setTimeout> | null = null;
  let copiedTimer: ReturnType<typeof setTimeout> | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let paneTimer: ReturnType<typeof setTimeout> | null = null;
  let retryAttempt = 0;
  let toastSeq = 0;
  /** The exit pose is held (fill: forwards) until the next show; focus restores it as a fallback. */
  let exiting = false;

  function handleWindowFocus() {
    if (exiting) playEnter();
  }

  const platform =
    typeof document !== 'undefined' ? (document.documentElement.dataset.platform ?? '') : '';
  /** The panel slides from the side nearest the tray icon: menu bar on top, taskbar at the bottom. */
  const slideDir = platform === 'windows' ? 1 : -1;
  /** macOS fades the native window alpha (vibrancy and shadow included), so CSS only translates. */
  const cssFades = platform !== 'mac';

  $effect(() => {
    document.documentElement.lang = locale === 'zh-CN' ? 'zh-CN' : 'en';
  });

  function applyConfigLocale(lang: string) {
    if (lang === 'zh-CN') locale = 'zh-CN';
    else if (lang === 'en') locale = 'en-US';
    else locale = detectInitialLocale();
  }

  function pushToast(next: Omit<Toast, 'id'>, ms: number) {
    toast = { ...next, id: ++toastSeq };
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      toast = null;
    }, ms);
    void keepLastRowVisible();
  }

  /** When the list is scrolled to the end, follow the extra bottom padding the toast reserves. */
  async function keepLastRowVisible() {
    const el = contentEl;
    if (!el) return;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 8;
    if (!atBottom || el.scrollHeight <= el.clientHeight) return;
    await tick();
    setTimeout(() => {
      el.scrollTo({ top: el.scrollHeight, behavior: reducedMotion() ? 'auto' : 'smooth' });
    }, DUR.std);
  }

  function showError(err: unknown) {
    const e = describeError(err, dict, locale);
    pushToast({ kind: 'err', text: e.text, detail: e.detail }, 4500);
  }

  function showInfo(msg: string) {
    pushToast({ kind: 'ok', text: msg }, 2400);
  }

  function scheduleRetry() {
    const delay = Math.min(RETRY_MAX_SECS, 2 ** retryAttempt);
    retryAttempt += 1;
    retryAt = Date.now() + delay * 1000;
    if (retryTimer) clearTimeout(retryTimer);
    retryTimer = setTimeout(() => {
      void refreshSnapshot();
    }, delay * 1000);
  }

  function applySnapshot(snap: HubSnapshotDto) {
    snapshot = snap;
    loadError = null;
    retryAttempt = 0;
    if (retryTimer) clearTimeout(retryTimer);
    applyConfigLocale(snap.language);
    if (!onboardingInitialized) {
      onboardingInitialized = true;
      // Align first-run condition with Rust: devices.length === 0 || roots.length === 0 (P1-20).
      if (!onboardingDismissed && (snap.devices.length === 0 || snap.roots.length === 0)) {
        onboardingActive = true;
      }
    }
  }

  /**
   * True between a `preferCached` read and its background `hub-snapshot` delivery. Any fresh read
   * clears it, so a background copy that was built before a user action never overwrites it.
   */
  let acceptBackgroundSnapshot = false;

  async function refreshSnapshot(preferCached = false) {
    if (!isTauriEnv()) return;
    acceptBackgroundSnapshot = preferCached;
    try {
      const snap = await ipc.hubSnapshot(preferCached);
      // A cached copy loses to anything newer that already arrived (background or fresh read).
      if (preferCached && !acceptBackgroundSnapshot && snapshot) return;
      applySnapshot(snap);
    } catch (e) {
      if (!snapshot) {
        // Nothing to show yet: leave "Connecting…" for an error state with retry + backoff.
        loadError = describeError(e, dict, locale);
        scheduleRetry();
      } else {
        showError(e);
      }
    }
  }

  async function retryNow() {
    if (retryTimer) clearTimeout(retryTimer);
    retrying = true;
    await refreshSnapshot();
    retrying = false;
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
      if (copiedTimer) clearTimeout(copiedTimer);
      copiedTimer = setTimeout(() => {
        copiedLink = false;
      }, 1200 + DUR.reduced * 2);
    } catch {
      showError(dict.errClipboard);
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
    if (paneTimer) clearTimeout(paneTimer);
    if (next === shownTab) {
      paneLeaving = false;
      return;
    }
    paneDir = TAB_ORDER.indexOf(next) >= TAB_ORDER.indexOf(shownTab) ? 1 : -1;
    // Old pane fades out (100ms), then the new one mounts at the top and rises.
    paneLeaving = true;
    paneTimer = setTimeout(() => {
      shownTab = activeTab;
      paneLeaving = false;
      if (contentEl) contentEl.scrollTop = 0;
    }, DUR.paneOut);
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

  /** Runs for minutes, so it stays out of `busyAction`; the snapshot says whether it is going on. */
  async function signIn(id: string, cancel: boolean) {
    try {
      await ipc.harnessSignIn(id, cancel);
    } catch (e) {
      showError(e);
    }
    await refreshSnapshot();
  }

  function showAccessGuide(open: boolean) {
    accessGuide = open;
    void ipc.setAccessGuideOpen(open).catch(() => {});
    if (!open) void refreshSnapshot();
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

  /** Liquid Glass popover open: spring-lift 8px + subtle 0.978 -> 1 scale (230ms). */
  function playEnter() {
    const el = stageEl;
    if (!el || typeof el.animate !== 'function') return;
    el.getAnimations().forEach((a) => a.cancel());
    exiting = false;
    const reduced = reducedMotion();
    el.animate(
      [
        {
          opacity: cssFades ? 0 : 1,
          transform: reduced ? 'none' : `translateY(${slideDir * 8}px) scale(0.978)`,
        },
        { opacity: 1, transform: 'none' },
      ],
      {
        duration: reduced ? DUR.reduced : 230,
        easing: reduced ? EASE_CSS.out : 'cubic-bezier(0.22, 1.12, 0.36, 1)',
      },
    );
  }

  /** Liquid Glass popover close: back toward the tray, 130ms ease-in, while Rust fades the window. */
  function playExit() {
    const el = stageEl;
    if (!el || typeof el.animate !== 'function') return;
    el.getAnimations().forEach((a) => a.cancel());
    exiting = true;
    const reduced = reducedMotion();
    el.animate(
      [
        { opacity: 1, transform: 'none' },
        {
          opacity: cssFades ? 0 : 1,
          transform: reduced ? 'none' : `translateY(${slideDir * 6}px) scale(0.985)`,
        },
      ],
      { duration: 130, easing: EASE_CSS.in, fill: 'forwards' },
    );
  }

  /** Which native material sits behind the WebView decides how translucent the layers are. */
  async function detectMaterial() {
    if (!isTauriEnv()) return;
    try {
      document.documentElement.dataset.material = await ipc.popoverMaterial();
    } catch {
      document.documentElement.dataset.material = 'none';
    }
  }

  function startTick() {
    if (tickTimer) return;
    nowMs = Date.now();
    tickTimer = setInterval(() => {
      nowMs = Date.now();
    }, 1000);
  }

  function stopTick() {
    if (tickTimer) clearInterval(tickTimer);
    tickTimer = null;
  }

  onMount(async () => {
    void detectMaterial();
    // Register every listener before the first snapshot so no Hub event is missed, then tell the
    // Hub we are ready: it keeps a freshly created window hidden until then (400 ms fallback).
    unlistenShown = await listenEvent('hub-popover-shown', () => {
      startTick();
      playEnter();
    });
    unlistenHiding = await listenEvent('hub-popover-hiding', () => {
      accessGuide = false;
      stopTick();
      playExit();
    });
    unlistenState = await listenEvent('hub-state-changed', () => {
      void refreshSnapshot();
    });
    unlistenSnapshot = await listenEvent<HubSnapshotDto>('hub-snapshot', (snap) => {
      if (!acceptBackgroundSnapshot) return;
      acceptBackgroundSnapshot = false;
      applySnapshot(snap);
    });
    unlistenGuide = await listenEvent('hub-access-guide', () => showAccessGuide(true));
    unlistenNav = await listenEvent<string>('hub-navigate-tab', (tab) => {
      if (tab === 'overview' || tab === 'pair' || tab === 'devices' || tab === 'settings') {
        finishOnboarding();
        switchTab(tab);
      }
    });
    await refreshSnapshot(true);
    // A device may have asked for the guide before this page was listening.
    if (await ipc.accessGuideOpen().catch(() => false)) showAccessGuide(true);
    await tick();
    if (isTauriEnv()) void ipc.popoverUiReady().catch(() => {});
    playEnter();
    startTick();
  });

  onDestroy(() => {
    unlistenState?.();
    unlistenNav?.();
    unlistenGuide?.();
    unlistenShown?.();
    unlistenHiding?.();
    unlistenSnapshot?.();
    stopTick();
    if (toastTimer) clearTimeout(toastTimer);
    if (copiedTimer) clearTimeout(copiedTimer);
    if (retryTimer) clearTimeout(retryTimer);
    if (paneTimer) clearTimeout(paneTimer);
  });
</script>

<svelte:window onkeydown={handleWindowKeydown} onfocus={handleWindowFocus} />

<main class="shell">
  <div class="shell-stage" bind:this={stageEl}>
    <header class="topbar" data-tauri-drag-region>
      <div class="brand" data-tauri-drag-region>
        <div class="brand-mark mono" aria-hidden="true">&gt;_</div>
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
            aria-label={snapshot.paused ? dict.resumeHub : dict.pauseHub}
            onclick={() => runAction('pause', () => ipc.setPaused(!snapshot!.paused))}
          >
            <Icon name={snapshot.paused ? 'play' : 'pause'} size={13} />
          </button>
        </div>
      {/if}
    </header>

    {#if !snapshot}
      {#if loadError}
        <div class="load-error" role="alert">
          <span class="load-error-icon"><Icon name="alert" size={18} /></span>
          <div class="load-error-title">{dict.loadFailed}</div>
          <div class="load-error-sub clamp-2" title={loadError.detail}>{loadError.text}</div>
          <button
            type="button"
            class="btn primary sm"
            class:busy={retrying}
            onclick={() => void retryNow()}
          >
            <span class="btn-label"><Icon name="refresh" size={12} /> {dict.retry}</span>
            {#if retrying}<span class="btn-spinner" aria-hidden="true"></span>{/if}
          </button>
          {#if !retrying && retryInSecs > 0}
            <div class="load-error-hint tnum">{fmt(dict.loadRetryIn, { n: retryInSecs })}</div>
          {/if}
        </div>
      {:else}
        <div class="loading-state" role="status" aria-busy="true" aria-label={dict.loading}>
          <div class="sk-nav skeleton"></div>
          <div class="sk-hero skeleton"></div>
          <div class="sk-title skeleton"></div>
          <div class="sk-group">
            {#each [0, 1, 2] as i (i)}
              <div class="sk-row">
                <span class="sk-badge skeleton"></span>
                <span class="sk-lines">
                  <span class="sk-line skeleton" style="width: 46%"></span>
                  <span class="sk-line short skeleton" style="width: 28%"></span>
                </span>
              </div>
            {/each}
          </div>
          <div class="loading-text">{dict.loading}</div>
        </div>
      {/if}
    {:else if accessGuide}
      <AccessGuide
        {dict}
        onOpenSettings={() => void ipc.openAccessibilitySettings().catch(showError)}
        onReRegister={() => void ipc.renewAccessibilityRequest().catch(showError)}
        onCheck={() => ipc.accessibilityGranted()}
        onClose={() => showAccessGuide(false)}
      />
    {:else if onboardingActive}
      <OnboardingFlow
        {dict}
        {snapshot}
        {qrPair}
        {copiedLink}
        {busyAction}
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
        {firewallStatus}
        onToggleAutostart={(enabled: boolean) =>
          runAction('autostart', async () => {
            await ipc.setAutostartEnabled(enabled);
          })}
        onCheckFirewall={() =>
          runAction('fw', async () => {
            firewallStatus = await ipc.checkFirewallStatus();
          })}
        onToggleTextHelper={(enabled: boolean) =>
          runAction('th', () => ipc.setTexthelperEnabled(enabled))}
        onOpenAxSettings={() => showAccessGuide(true)}
        onComplete={finishOnboarding}
      />
    {:else}
      <nav class="nav-wrap">
        <SegmentedControl
          options={navOptions}
          value={activeTab}
          onchange={(val) => switchTab(val as TabId)}
        />
      </nav>

      <div class="content" class:has-toast={toast !== null} bind:this={contentEl}>
        {#if !snapshot.listening}
          <div class="banner err" role="alert" transition:expand={{ gap: 12 }}>
            <Icon name="alert" size={14} />
            <div class="banner-body">
              <div class="banner-title">{dict.statusListenError}</div>
              {#if snapshot.serverError}
                <div class="banner-sub mono clamp-2" title={snapshot.serverError}>
                  {snapshot.serverError}
                </div>
              {/if}
            </div>
          </div>
        {/if}

        {#if snapshot.updateInfo?.updateAvailable && snapshot.updateInfo.latestVersion}
          <div class="banner info" transition:expand={{ gap: 12 }}>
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
          {busyAction}
          onApproveSas={(pairId) => runAction('sas-ok', () => ipc.approveSasPair(pairId))}
          onDenySas={(pairId) => runAction('sas-deny', () => ipc.denySasPair(pairId))}
          onApproveTextBinding={(bindingId, idx) =>
            runAction(`th-ok-${bindingId}`, () => ipc.approveTextBinding(bindingId, idx))}
          onDenyTextBinding={(bindingId) =>
            runAction(`th-deny-${bindingId}`, async () => {
              await ipc.denyTextBinding(bindingId);
            })}
        />

        <div class="pane-host" class:leaving={paneLeaving} style={`--pane-dir: ${paneDir}`}>
          {#if shownTab === 'overview'}
            <OverviewTab
              {dict}
              {locale}
              {snapshot}
              {busyAction}
              onRescanEngines={() => runAction('rescan', () => ipc.refreshEngines())}
              onRefreshUsage={() => runAction('usage', () => ipc.refreshUsageStats())}
              onToggleEngine={(eng: EngineRowDto, enabled: boolean) =>
                runAction(`eng-${eng.id}`, () => ipc.setEngineEnabled(eng.id, enabled))}
              onSetEngineSource={(id: string, source: string) =>
                runAction(`source-${id}`, () => ipc.setEngineSource(id, source))}
              onSaveEnginePath={(id: string, path: string) =>
                runAction(`path-${id}`, () => ipc.setEnginePath(id, path))}
              onSignIn={(id: string, cancel: boolean) => void signIn(id, cancel)}
              onGoPair={() => switchTab('pair')}
              onNotify={showInfo}
              onError={showError}
            />
          {:else if shownTab === 'pair'}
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
          {:else if shownTab === 'devices'}
            <DevicesTab
              {dict}
              {snapshot}
              {nowMs}
              {busyAction}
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
              onOpenAxSettings={() => showAccessGuide(true)}
              onToggleSkydive={(enabled: boolean) => runAction('skydive', () => ipc.setSkydiveEnabled(enabled))}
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
                  showInfo(
                    res.removedBlobs > 0
                      ? fmt(dict.cacheClearedCount, { n: res.removedBlobs })
                      : dict.cacheCleared,
                  );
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
      </div>
    {/if}
  </div>

  {#if toast}
    {#key toast.id}
      <div
        class="floating-toast {toast.kind}"
        role={toast.kind === 'err' ? 'alert' : 'status'}
        title={toast.detail}
        in:rise|global={{ y: 8 }}
        out:fall|global={{ y: 4 }}
      >
        <span class="toast-icon">
          <Icon name={toast.kind === 'err' ? 'alert' : 'check'} size={13} />
        </span>
        <span class="clamp-2">{toast.text}</span>
      </div>
    {/key}
  {/if}
</main>

<style>
  .topbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 14px 16px 10px;
    gap: 12px;
    flex-shrink: 0;
  }

  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
  }

  .brand-mark {
    width: 30px;
    height: 30px;
    border-radius: 9px;
    background: var(--ink);
    color: var(--on-ink);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: var(--fs-body);
    font-weight: 700;
    letter-spacing: -0.05em;
    flex-shrink: 0;
  }

  .brand-meta {
    min-width: 0;
  }

  .brand-title {
    font-size: var(--fs-title);
    font-weight: var(--fw-semibold);
    letter-spacing: -0.012em;
    line-height: 1.2;
    color: var(--text-1);
  }

  .brand-sub {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    line-height: 1.3;
  }

  .top-actions {
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .paused-btn {
    background: var(--ink);
    color: var(--on-ink);
  }
  .paused-btn:hover:not(:disabled) {
    background: color-mix(in srgb, var(--ink) 86%, transparent);
    color: var(--on-ink);
  }

  .nav-wrap {
    padding: 2px 16px 4px;
    flex-shrink: 0;
  }

  .banner {
    display: flex;
    align-items: flex-start;
    gap: 8px;
    padding: 10px 12px;
    border-radius: var(--radius-md);
    font-size: var(--fs-footnote);
  }
  .banner.err {
    background: var(--err-soft);
    color: var(--err);
    border: 0.5px solid color-mix(in srgb, var(--err) 30%, transparent);
  }
  .banner.info {
    background: var(--card);
    color: var(--text-1);
    border: 0.5px solid var(--border);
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
    font-size: var(--fs-caption);
    opacity: 0.85;
    margin-top: 2px;
  }

  /* Loading skeleton mirrors the overview layout so data arrival does not reflow much. */
  .loading-state {
    flex: 1;
    display: flex;
    flex-direction: column;
    gap: 12px;
    padding: 2px 16px 16px;
  }
  .sk-nav {
    height: 32px;
    border-radius: var(--radius-full);
    margin-bottom: 4px;
  }
  .sk-hero {
    height: 92px;
    border-radius: var(--radius-card);
  }
  .sk-title {
    width: 84px;
    height: 10px;
    margin: 6px 4px 0;
  }
  .sk-group {
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    padding: 4px 0;
  }
  .sk-row {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 9px 11px;
  }
  .sk-badge {
    width: 30px;
    height: 30px;
    border-radius: 8px;
    flex-shrink: 0;
  }
  .sk-lines {
    flex: 1;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .sk-line {
    height: 9px;
    border-radius: var(--radius-xs);
  }
  .sk-line.short {
    height: 8px;
  }
  .loading-text {
    margin-top: auto;
    text-align: center;
    font-size: var(--fs-caption);
    color: var(--text-3);
  }

  .load-error {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 8px;
    padding: 0 32px 32px;
    text-align: center;
    animation: rise var(--dur-std) var(--ease-out) both;
  }
  .load-error-icon {
    width: 44px;
    height: 44px;
    border-radius: 14px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    background: var(--surface);
    color: var(--text-2);
    margin-bottom: 4px;
  }
  .load-error-title {
    font-size: var(--fs-display);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
  }
  .load-error-sub {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    line-height: 1.45;
    margin-bottom: 8px;
    max-width: 280px;
  }
  .load-error-hint {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }
  .btn-label {
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }

  .floating-toast {
    position: absolute;
    left: 16px;
    right: 16px;
    bottom: 16px;
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 10px 12px;
    border-radius: var(--radius-md);
    font-size: var(--fs-footnote);
    font-weight: var(--fw-medium);
    line-height: 1.35;
    box-shadow: var(--shadow-float);
    z-index: 20;
  }
  .toast-icon {
    display: inline-flex;
    flex-shrink: 0;
  }
  .floating-toast.err {
    background: var(--err);
    color: var(--on-err);
  }
  .floating-toast.ok {
    background: var(--ink);
    color: var(--on-ink);
  }
</style>
