<script lang="ts">
  import { fmt, type Dict, type Locale } from '../lib/i18n';
  import type {
    FirewallStatusDto,
    HubSnapshotDto,
    NormMode,
    QueueMode,
    StorageStatsDto,
  } from '../lib/types';
  import { expand, fadeQuick } from '../lib/motion';
  import Icon from './Icons.svelte';
  import SegmentedControl from './SegmentedControl.svelte';
  import Toggle from './Toggle.svelte';

  let {
    dict,
    locale,
    snapshot,
    storage = null,
    firewallStatus = null,
    busyAction,
    diagExportedPath,
    onSetGlobalCap,
    onPickFolder,
    onAddManualRoot,
    onRemoveRoot,
    onToggleTextHelper,
    onOpenAxSettings,
    onToggleSkydive,
    onToggleDiscovery,
    onSetQueueMode,
    onToggleAutostart,
    onSavePort,
    onSaveWorktreeDir,
    onSetLogLevel,
    onClearCache,
    onCheckFirewall,
    onCheckUpdates,
    onExportDiag,
    onToggleLocale,
    onTogglePause,
    onQuit,
  }: {
    dict: Dict;
    locale: Locale;
    snapshot: HubSnapshotDto;
    storage?: StorageStatsDto | null;
    firewallStatus?: FirewallStatusDto | null;
    busyAction: string | null;
    diagExportedPath: string | null;
    onSetGlobalCap: (cap: NormMode) => void;
    onPickFolder: () => void;
    onAddManualRoot: (path: string) => void;
    onRemoveRoot: (path: string) => void;
    onToggleTextHelper: (enabled: boolean) => void;
    onOpenAxSettings: (skydive?: boolean) => void;
    onToggleSkydive: (enabled: boolean) => void;
    onToggleDiscovery: (enabled: boolean) => void;
    onSetQueueMode: (mode: QueueMode) => void;
    onToggleAutostart: (enabled: boolean) => void;
    onSavePort: (port: number) => void;
    onSaveWorktreeDir: (dir: string) => void;
    onSetLogLevel: (level: string) => void;
    onClearCache: () => void;
    onCheckFirewall: () => void;
    onCheckUpdates: () => void;
    onExportDiag: () => void;
    onToggleLocale: () => void;
    onTogglePause: () => void;
    onQuit: () => void;
  } = $props();

  /** Cap change waiting for confirmation: upgrades to `full` and every downgrade. */
  let pendingCap = $state<NormMode | null>(null);
  let confirmRemoveRoot = $state<string | null>(null);
  let showManualPath = $state(false);
  let manualPathDraft = $state('');
  let portDraft = $state<string | null>(null);
  let worktreeDraft = $state<string | null>(null);

  let capOptions = $derived([
    { value: 'read_only', label: dict.capReadOnly },
    { value: 'ask', label: dict.capAsk },
    { value: 'auto_edit', label: dict.capAutoEdit },
    { value: 'full', label: dict.capFull },
  ]);

  let queueOptions = $derived([
    { value: 'hub', label: dict.queueHub },
    { value: 'native', label: dict.queueNative },
  ]);

  let logLevelOptions = $derived([
    { value: 'error', label: dict.logError },
    { value: 'warn', label: dict.logWarn },
    { value: 'info', label: dict.logInfo },
    { value: 'debug', label: dict.logDebug },
  ]);

  let activeCapDescription = $derived.by(() => {
    if (snapshot.globalCap === 'read_only') return dict.capDescReadOnly;
    if (snapshot.globalCap === 'ask') return dict.capDescAsk;
    if (snapshot.globalCap === 'full') return dict.capDescFull;
    return dict.capDescAutoEdit;
  });

  function formatBytes(n: number): string {
    if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MB`;
    if (n >= 1024) return `${(n / 1024).toFixed(1)} KB`;
    return `${n} B`;
  }

  function compactPath(p: string): string {
    return p
      .replace(/^\/Users\/[^/]+/, '~')
      .replace(/^\/home\/[^/]+/, '~')
      .replace(/^[A-Za-z]:\\Users\\[^\\]+/, '~');
  }

  function folderName(p: string): string {
    const parts = p.split(/[/\\]/).filter(Boolean);
    return parts[parts.length - 1] ?? p;
  }

  const CAP_RANK: Record<string, number> = { read_only: 0, ask: 1, auto_edit: 2, full: 3 };

  function capLabel(cap: string): string {
    return capOptions.find((o) => o.value === cap)?.label ?? cap;
  }

  function requestCapChange(val: string) {
    const current = snapshot.globalCap;
    if (val === current) {
      pendingCap = null;
      return;
    }
    const isUpgradeToFull = val === 'full';
    const isDowngrade = (CAP_RANK[val] ?? 0) < (CAP_RANK[current] ?? 0);
    if (isUpgradeToFull || isDowngrade) {
      pendingCap = val as NormMode;
      return;
    }
    pendingCap = null;
    onSetGlobalCap(val as NormMode);
  }

  function submitManualRoot() {
    const trimmed = manualPathDraft.trim();
    if (!trimmed) return;
    onAddManualRoot(trimmed);
    manualPathDraft = '';
    showManualPath = false;
  }

  function submitPort() {
    const parsed = Number.parseInt(portDraft ?? String(snapshot.configuredPort), 10);
    if (Number.isFinite(parsed) && parsed >= 1024 && parsed <= 65535) {
      onSavePort(parsed);
      portDraft = null;
    }
  }

  function submitWorktreeDir() {
    const val = (worktreeDraft ?? snapshot.worktreeDir).trim();
    if (!val) return;
    onSaveWorktreeDir(val);
    worktreeDraft = null;
  }
</script>

<div class="tab-pane">
  <!-- 1. Global Permission Cap -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.globalCapTitle}</span>
    </div>
    <div class="card stack-sm">
      <SegmentedControl
        options={capOptions}
        value={snapshot.globalCap}
        compact={true}
        ariaLabel={dict.globalCapTitle}
        keyboardSelects={false}
        onchange={requestCapChange}
      />
      <p class="cap-desc">{activeCapDescription}</p>

      {#if pendingCap}
        {@const target = pendingCap}
        <div class="warn-box" transition:expand={{ gap: 9 }}>
          <div class="warn-line">
            <Icon name="alert" size={13} />
            <span>
              {target === 'full' ? dict.capFullWarn : fmt(dict.capDowngradeWarn, { cap: capLabel(target) })}
            </span>
          </div>
          <div class="warn-actions">
            <button type="button" class="btn ghost sm" onclick={() => (pendingCap = null)}>
              {dict.cancel}
            </button>
            <button
              type="button"
              class="btn sm"
              class:danger-solid={target === 'full'}
              class:primary={target !== 'full'}
              onclick={() => {
                // Read the value before clearing: `target` is derived from `pendingCap`.
                const cap = pendingCap;
                pendingCap = null;
                if (cap) onSetGlobalCap(cap);
              }}
            >
              {target === 'full' ? dict.confirm : dict.capDowngradeConfirm}
            </button>
          </div>
        </div>
      {/if}
    </div>
  </section>

  <!-- 2. Authorized Project Folders (with two-step remove confirmation; P1-24) -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.rootsTitle}</span>
      <button type="button" class="link-action" onclick={onPickFolder}>
        <Icon name="plus" size={12} />
        {dict.addFolder}
      </button>
    </div>

    <div class="group-card">
      {#if snapshot.roots.length === 0}
        <div class="empty-row">{dict.rootsEmpty}</div>
      {:else}
        {#each snapshot.roots as root, idx (root)}
          {#if idx > 0}
            <div class="group-divider"></div>
          {/if}
          <div class="folder-row">
            <span class="folder-icon">
              <Icon name="folder" size={14} />
            </span>
            <div class="folder-text">
              <div class="folder-name truncate">{folderName(root)}</div>
              <div class="folder-path mono truncate" title={root}>{compactPath(root)}</div>
            </div>
            <button
              type="button"
              class="del-btn"
              title={dict.removeRoot}
              aria-label={`${dict.removeRoot} · ${folderName(root)}`}
              aria-expanded={confirmRemoveRoot === root}
              onclick={() => {
                confirmRemoveRoot = confirmRemoveRoot === root ? null : root;
              }}
            >
              <Icon name="x" size={12.5} />
            </button>
          </div>
          {#if confirmRemoveRoot === root}
            <div class="root-confirm-bar" transition:expand>
              <span class="root-confirm-text">{dict.rootRemoveHint}</span>
              <div class="warn-actions">
                <button
                  type="button"
                  class="btn ghost sm"
                  onclick={() => (confirmRemoveRoot = null)}
                >
                  {dict.cancel}
                </button>
                <button
                  type="button"
                  class="btn danger-solid sm"
                  onclick={() => {
                    confirmRemoveRoot = null;
                    onRemoveRoot(root);
                  }}
                >
                  {dict.rootRemoveConfirm}
                </button>
              </div>
            </div>
          {/if}
        {/each}
      {/if}

      <div class="group-divider"></div>
      <div class="manual-footer">
        {#if showManualPath}
          <div class="manual-row" in:fadeQuick>
            <input
              type="text"
              class="text-input mono"
              placeholder={dict.addPathPlaceholder}
              aria-label={dict.addManualToggle}
              bind:value={manualPathDraft}
              onkeydown={(e) => {
                if (e.key === 'Enter') submitManualRoot();
              }}
            />
            <button
              type="button"
              class="btn primary sm"
              disabled={!manualPathDraft.trim()}
              onclick={submitManualRoot}
            >
              {dict.add}
            </button>
          </div>
        {:else}
          <button
            type="button"
            class="manual-toggle"
            onclick={() => (showManualPath = true)}
          >
            {dict.addManualToggle}
          </button>
        {/if}
      </div>
    </div>
  </section>

  <!-- 3. Text Input Helper -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.textHelperTitle}</span>
    </div>
    <div class="group-card">
      <div class="setting-row">
        <div class="setting-text">
          <div class="setting-label">{dict.textHelperTitle}</div>
          <div class="setting-desc">{dict.textHelperDesc}</div>
        </div>
        <Toggle
          checked={snapshot.texthelper.enabled}
          ariaLabel={dict.textHelperTitle}
          onchange={onToggleTextHelper}
        />
      </div>

      <div class="group-divider"></div>

      <div class="perm-row">
        <span
          class="perm-pill"
          class:ok={snapshot.texthelper.permission === 'granted'}
          class:warn={snapshot.texthelper.permission === 'denied'}
        >
          <Icon
            name={snapshot.texthelper.permission === 'granted' ? 'check' : 'alert'}
            size={11.5}
          />
          {#if snapshot.texthelper.permission === 'granted'}
            {dict.permGranted}
          {:else if snapshot.texthelper.permission === 'denied'}
            {dict.permDenied}
          {:else}
            {dict.permUnsupported}
          {/if}
        </span>

        {#if snapshot.texthelper.permission !== 'granted'}
          <button type="button" class="btn ghost sm" onclick={() => onOpenAxSettings()}>
            {dict.permAxGuide}
          </button>
        {/if}
      </div>
    </div>
  </section>

  {#if typeof snapshot.skydiveEnabled === 'boolean'}
    <section class="section">
      <div class="group-card">
        <div class="setting-row">
          <div class="setting-text">
            <div class="setting-label">{dict.skydiveTitle}</div>
            <div class="setting-desc">{dict.skydiveDesc}</div>
          </div>
          <Toggle
            checked={snapshot.skydiveEnabled}
            disabled={busyAction !== null}
            ariaLabel={dict.skydiveTitle}
            onchange={onToggleSkydive}
          />
        </div>
        {#if snapshot.skydiveEnabled && snapshot.skydiveAllowed === false}
          <div class="group-divider"></div>
          <div class="perm-row">
            <span class="perm-pill warn"><Icon name="alert" size={11.5} /> {dict.permSkydive}</span>
            <button type="button" class="btn ghost sm" onclick={() => onOpenAxSettings(true)}>{dict.permAxGuide}</button>
          </div>
        {/if}
      </div>
    </section>
  {/if}

  <!-- 4. Connection, Startup & Queue -->
  <section class="section">
    <div class="group-card">
      <div class="setting-row">
        <div class="setting-text">
          <div class="setting-label">{dict.autostartTitle}</div>
          <div class="setting-desc">{dict.autostartDesc}</div>
        </div>
        <Toggle
          checked={snapshot.autostartEnabled}
          ariaLabel={dict.autostartTitle}
          onchange={onToggleAutostart}
        />
      </div>

      <div class="group-divider"></div>

      <div class="setting-row">
        <div class="setting-text">
          <div class="setting-label">{dict.discoveryTitle}</div>
          <div class="setting-desc">{dict.discoveryDesc}</div>
        </div>
        <Toggle
          checked={snapshot.discoveryPairing}
          ariaLabel={dict.discoveryTitle}
          onchange={onToggleDiscovery}
        />
      </div>

      <div class="group-divider"></div>

      <div class="setting-col">
        <div class="setting-label">{dict.queueModeTitle}</div>
        <SegmentedControl
          options={queueOptions}
          value={snapshot.queueMode}
          compact={true}
          ariaLabel={dict.queueModeTitle}
          onchange={(m) => onSetQueueMode(m as QueueMode)}
        />
        <div class="setting-desc">
          {snapshot.queueMode === 'native' ? dict.queueNativeDesc : dict.queueHubDesc}
        </div>
      </div>
    </div>
  </section>

  <!-- 5. Network & Advanced Settings -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.advancedTitle}</span>
    </div>
    <div class="card stack-sm">
      <div class="field-row">
        <label class="field-label" for="hub-port-input">{dict.portLabel}</label>
        <div class="field-inline">
          <input
            id="hub-port-input"
            type="text"
            class="text-input mono"
            value={portDraft ?? String(snapshot.configuredPort)}
            oninput={(e) => {
              portDraft = (e.currentTarget as HTMLInputElement).value;
            }}
            onkeydown={(e) => {
              if (e.key === 'Enter') submitPort();
            }}
          />
          <button type="button" class="btn ghost sm" onclick={submitPort}>
            {dict.save}
          </button>
        </div>
        <span class="field-hint">{dict.portRestartNote}</span>
      </div>

      <div class="field-row">
        <label class="field-label" for="hub-wt-input">{dict.worktreeDirLabel}</label>
        <div class="field-inline">
          <input
            id="hub-wt-input"
            type="text"
            class="text-input mono"
            value={worktreeDraft ?? snapshot.worktreeDir}
            oninput={(e) => {
              worktreeDraft = (e.currentTarget as HTMLInputElement).value;
            }}
            onkeydown={(e) => {
              if (e.key === 'Enter') submitWorktreeDir();
            }}
          />
          <button type="button" class="btn ghost sm" onclick={submitWorktreeDir}>
            {dict.save}
          </button>
        </div>
      </div>

      <div class="field-row">
        <span class="field-label">{dict.logLevelLabel}</span>
        <SegmentedControl
          options={logLevelOptions}
          value={snapshot.logLevel}
          compact={true}
          ariaLabel={dict.logLevelLabel}
          onchange={(lvl) => onSetLogLevel(lvl)}
        />
      </div>

      <div class="field-inline">
        <button
          type="button"
          class="btn ghost sm full"
          class:busy={busyAction === 'fw'}
          onclick={onCheckFirewall}
        >
          <span class="btn-label"><Icon name="shield" size={12} /> {dict.firewallCheck}</span>
          {#if busyAction === 'fw'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
        </button>
      </div>
      {#if firewallStatus}
        <div class="fw-note mono" transition:expand={{ gap: 9 }}>{firewallStatus.detail}</div>
      {/if}
    </div>
  </section>

  <!-- 6. Storage, Diagnostics & Updates -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.storageTitle}</span>
      <span class="mono subtle version-tag">v{snapshot.version} Beta</span>
    </div>
    <div class="card stack-sm">
      {#if storage}
        <div class="stat-grid">
          <div class="stat-cell">
            <span class="stat-label">{dict.storageDb}</span>
            <span class="stat-val tnum">{formatBytes(storage.dbBytes)}</span>
          </div>
          <div class="stat-cell">
            <span class="stat-label">{dict.storageBlobs}</span>
            <span class="stat-val tnum">{formatBytes(storage.blobsBytes)}</span>
          </div>
          <div class="stat-cell">
            <span class="stat-label">{dict.storageWorktrees}</span>
            <span class="stat-val tnum">{formatBytes(storage.worktreesBytes)}</span>
          </div>
        </div>
      {:else}
        <div class="stat-grid" role="status" aria-busy="true" aria-label={dict.storageLoading}>
          {#each [0, 1, 2] as i (i)}
            <div class="stat-cell">
              <span class="sk-line skeleton" style="width: 60%"></span>
              <span class="sk-line tall skeleton" style="width: 44%"></span>
            </div>
          {/each}
        </div>
      {/if}

      <div class="btn-row-2">
        <button
          type="button"
          class="btn ghost sm full"
          class:busy={busyAction === 'cache'}
          onclick={onClearCache}
        >
          <span class="btn-label"><Icon name="trash" size={12} /> {dict.clearCache}</span>
          {#if busyAction === 'cache'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
        </button>
        <button
          type="button"
          class="btn ghost sm full"
          class:busy={busyAction === 'upd'}
          onclick={onCheckUpdates}
        >
          <span class="btn-label"><Icon name="refresh" size={12} /> {dict.checkUpdates}</span>
          {#if busyAction === 'upd'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
        </button>
      </div>

      <button
        type="button"
        class="btn ghost full"
        class:busy={busyAction === 'diag'}
        onclick={onExportDiag}
      >
        <span class="btn-label"><Icon name="download" size={13} /> {dict.exportDiag}</span>
        {#if busyAction === 'diag'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
      </button>

      {#if diagExportedPath}
        <div class="diag-toast mono truncate" title={diagExportedPath} transition:expand={{ gap: 9 }}>
          {dict.diagExported} {compactPath(diagExportedPath)}
        </div>
      {/if}
    </div>
  </section>

  <!-- System Action Footer -->
  <div class="sys-footer">
    <button type="button" class="btn ghost sm" onclick={onToggleLocale}>
      <Icon name="globe" size={12} />
      {locale === 'zh-CN' ? 'English' : '中文'}
    </button>
    <div class="sys-right">
      <button type="button" class="btn ghost sm" onclick={onTogglePause}>
        <Icon name={snapshot.paused ? 'play' : 'pause'} size={11.5} />
        {snapshot.paused ? dict.resumeHub : dict.pauseHub}
      </button>
      <button type="button" class="btn danger sm" onclick={onQuit}>
        <Icon name="power" size={12} />
        {dict.quit}
      </button>
    </div>
  </div>
</div>

<style>
  .stack-sm {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .cap-desc {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    line-height: 1.5;
    padding: 0 2px;
  }

  /* Confirmation drawers are neutral; only the confirm button carries meaning (accent / red). */
  .warn-box {
    background: var(--surface);
    border-radius: var(--radius-md);
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .warn-box :global(.btn.ghost),
  .root-confirm-bar :global(.btn.ghost) {
    background: var(--card-solid);
    box-shadow: 0 0 0 0.5px var(--border);
  }

  .warn-line {
    display: flex;
    align-items: flex-start;
    gap: 8px;
    font-size: var(--fs-footnote);
    line-height: 1.5;
    color: var(--text-1);
  }
  .warn-line :global(svg) {
    flex-shrink: 0;
    margin-top: 2px;
    color: var(--text-2);
  }

  .warn-actions {
    display: flex;
    justify-content: flex-end;
    gap: 8px;
  }

  .root-confirm-bar {
    margin: 0 12px 12px;
    padding: 12px;
    border-radius: var(--radius-md);
    background: var(--surface);
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .root-confirm-text {
    font-size: var(--fs-footnote);
    color: var(--text-1);
    line-height: 1.5;
  }

  .version-tag {
    font-size: var(--fs-footnote);
  }

  .btn-label {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }

  .sk-line {
    display: block;
    height: 8px;
    border-radius: var(--radius-xs);
  }
  .sk-line.tall {
    height: 12px;
    margin-top: 4px;
  }

  .empty-row {
    padding: 20px 16px;
    font-size: var(--fs-footnote);
    color: var(--text-3);
    text-align: center;
  }

  .folder-row {
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 10px 12px;
  }

  .folder-icon {
    width: 28px;
    height: 28px;
    border-radius: var(--radius-sm);
    background: var(--surface);
    color: var(--text-2);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }

  .folder-text {
    flex: 1;
    min-width: 0;
  }

  .folder-name {
    font-size: var(--fs-body);
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }

  .folder-path {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }

  .del-btn {
    width: 28px;
    height: 28px;
    border-radius: var(--radius-full);
    color: var(--text-3);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .del-btn:hover {
    background: var(--hover-overlay);
    color: var(--text-1);
  }
  .del-btn[aria-expanded='true'] {
    background: var(--select-soft);
    color: var(--text-1);
  }

  .manual-footer {
    padding: 8px 12px;
  }

  .manual-toggle {
    width: 100%;
    min-height: 28px;
    text-align: left;
    font-size: var(--fs-footnote);
    color: var(--text-2);
    padding: 0;
    border-radius: var(--radius-xs);
  }
  .manual-toggle:hover {
    color: var(--text-1);
  }

  .manual-row {
    display: flex;
    gap: 8px;
    align-items: center;
  }

  .setting-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding: 12px;
  }

  .setting-col {
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding: 12px;
  }

  .setting-text {
    flex: 1;
    min-width: 0;
  }

  .setting-label {
    font-size: var(--fs-body);
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }

  .setting-desc {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    margin-top: 2px;
    line-height: 1.45;
  }
  .setting-col .setting-desc {
    margin-top: 0;
  }

  .perm-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 10px 12px;
  }

  .perm-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    min-width: 0;
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .perm-pill.ok {
    color: var(--text-1);
  }
  .perm-pill.warn {
    color: var(--text-2);
  }

  .field-row {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .field-label {
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .field-inline {
    display: flex;
    gap: 8px;
    align-items: center;
  }
  .field-hint {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }
  .fw-note {
    font-size: var(--fs-caption);
    color: var(--text-2);
    background: var(--surface);
    padding: 8px 10px;
    border-radius: var(--radius-sm);
    line-height: 1.45;
  }

  .stat-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 8px;
  }

  .stat-cell {
    background: var(--surface);
    border-radius: var(--radius-sm);
    padding: 8px 10px;
    display: flex;
    flex-direction: column;
    gap: 2px;
    min-width: 0;
  }

  .stat-label {
    font-size: var(--fs-caption);
    color: var(--text-3);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .stat-val {
    font-size: var(--fs-body);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
    white-space: nowrap;
  }

  .btn-row-2 {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px;
  }

  .diag-toast {
    font-size: var(--fs-caption);
    color: var(--text-2);
    background: var(--surface);
    padding: 6px 10px;
    border-radius: var(--radius-xs);
  }

  .sys-footer {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding-top: 4px;
  }

  .sys-right {
    display: flex;
    gap: 8px;
  }
</style>
