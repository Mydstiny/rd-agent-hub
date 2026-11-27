<script lang="ts">
  import type { Dict, Locale } from '../lib/i18n';
  import type { HubSnapshotDto, NormMode, QueueMode } from '../lib/types';
  import Icon from './Icons.svelte';
  import SegmentedControl from './SegmentedControl.svelte';
  import Toggle from './Toggle.svelte';

  let {
    dict,
    locale,
    snapshot,
    busyAction,
    diagExportedPath,
    onSetGlobalCap,
    onPickFolder,
    onAddManualRoot,
    onRemoveRoot,
    onToggleTextHelper,
    onOpenAxSettings,
    onToggleDiscovery,
    onSetQueueMode,
    onExportDiag,
    onToggleLocale,
    onTogglePause,
    onQuit,
  }: {
    dict: Dict;
    locale: Locale;
    snapshot: HubSnapshotDto;
    busyAction: string | null;
    diagExportedPath: string | null;
    onSetGlobalCap: (cap: NormMode) => void;
    onPickFolder: () => void;
    onAddManualRoot: (path: string) => void;
    onRemoveRoot: (path: string) => void;
    onToggleTextHelper: (enabled: boolean) => void;
    onOpenAxSettings: () => void;
    onToggleDiscovery: (enabled: boolean) => void;
    onSetQueueMode: (mode: QueueMode) => void;
    onExportDiag: () => void;
    onToggleLocale: () => void;
    onTogglePause: () => void;
    onQuit: () => void;
  } = $props();

  let confirmGlobalFull = $state(false);
  let showManualPath = $state(false);
  let manualPathDraft = $state('');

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
    return p.replace(/^\/Users\/[^/]+/, '~');
  }

  function folderName(p: string): string {
    const parts = p.split('/').filter(Boolean);
    return parts[parts.length - 1] ?? p;
  }

  function requestCapChange(val: string) {
    if (val === 'full' && snapshot.globalCap !== 'full') {
      confirmGlobalFull = true;
      return;
    }
    confirmGlobalFull = false;
    onSetGlobalCap(val as NormMode);
  }

  function submitManualRoot() {
    const trimmed = manualPathDraft.trim();
    if (!trimmed) return;
    onAddManualRoot(trimmed);
    manualPathDraft = '';
    showManualPath = false;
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
        onchange={requestCapChange}
      />
      <p class="cap-desc">{activeCapDescription}</p>

      {#if confirmGlobalFull}
        <div class="warn-box">
          <div class="warn-line">
            <Icon name="alert" size={13} />
            <span>{dict.capFullWarn}</span>
          </div>
          <div class="warn-actions">
            <button type="button" class="btn ghost sm" onclick={() => (confirmGlobalFull = false)}>
              {dict.cancel}
            </button>
            <button
              type="button"
              class="btn danger-solid sm"
              onclick={() => {
                confirmGlobalFull = false;
                onSetGlobalCap('full');
              }}
            >
              {dict.confirm}
            </button>
          </div>
        </div>
      {/if}
    </div>
  </section>

  <!-- 2. Authorized Project Folders -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.rootsTitle}</span>
      <button type="button" class="link-btn" onclick={onPickFolder}>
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
              title="Remove"
              onclick={() => onRemoveRoot(root)}
            >
              <Icon name="x" size={12.5} />
            </button>
          </div>
        {/each}
      {/if}

      <div class="group-divider"></div>
      <div class="manual-footer">
        {#if showManualPath}
          <div class="manual-row">
            <input
              type="text"
              class="text-input mono"
              placeholder={dict.addPathPlaceholder}
              bind:value={manualPathDraft}
              onkeydown={(e) => {
                if (e.key === 'Enter') submitManualRoot();
              }}
            />
            <button
              type="button"
              class="btn accent sm"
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
          <button type="button" class="btn ghost sm" onclick={onOpenAxSettings}>
            {dict.openAxSettings}
            <Icon name="external" size={11} />
          </button>
        {/if}
      </div>
    </div>
  </section>

  <!-- 4. Connection & Queue -->
  <section class="section">
    <div class="group-card">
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

      <div class="setting-row">
        <div class="setting-label">{dict.queueModeTitle}</div>
        <div class="queue-seg">
          <SegmentedControl
            options={queueOptions}
            value={snapshot.queueMode}
            compact={true}
            onchange={(m) => onSetQueueMode(m as QueueMode)}
          />
        </div>
      </div>
    </div>
  </section>

  <!-- 5. Storage & Diagnostics -->
  <section class="section">
    <div class="section-head">
      <span class="section-title">{dict.storageTitle}</span>
      <span class="mono subtle" style="font-size: 10.5px;">v{snapshot.version}</span>
    </div>
    <div class="card stack-sm">
      <div class="stat-grid">
        <div class="stat-cell">
          <span class="stat-label">{dict.storageDb}</span>
          <span class="stat-val mono">{formatBytes(snapshot.storage.dbBytes)}</span>
        </div>
        <div class="stat-cell">
          <span class="stat-label">{dict.storageBlobs}</span>
          <span class="stat-val mono">{formatBytes(snapshot.storage.blobsBytes)}</span>
        </div>
        <div class="stat-cell">
          <span class="stat-label">{dict.storageWorktrees}</span>
          <span class="stat-val mono">{formatBytes(snapshot.storage.worktreesBytes)}</span>
        </div>
      </div>

      <button
        type="button"
        class="btn ghost full"
        disabled={busyAction === 'diag'}
        onclick={onExportDiag}
      >
        <Icon name="download" size={13} />
        {dict.exportDiag}
      </button>

      {#if diagExportedPath}
        <div class="diag-toast mono truncate" title={diagExportedPath}>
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
    gap: 9px;
  }

  .cap-desc {
    font-size: 11px;
    color: var(--text-3);
    line-height: 1.4;
    padding: 0 2px;
  }

  .warn-box {
    background: var(--warn-soft);
    border: 0.5px solid color-mix(in srgb, var(--warn) 36%, transparent);
    border-radius: var(--radius-md);
    padding: 9px 10px;
    display: flex;
    flex-direction: column;
    gap: 8px;
    animation: cardReveal 160ms var(--ease-spring);
  }

  .warn-line {
    display: flex;
    align-items: flex-start;
    gap: 6px;
    font-size: 11.5px;
    color: var(--warn);
  }

  .warn-actions {
    display: flex;
    justify-content: flex-end;
    gap: 6px;
  }

  .link-btn {
    display: inline-flex;
    align-items: center;
    gap: 3px;
    font-size: 11.5px;
    font-weight: 500;
    color: var(--accent);
    padding: 2px 6px;
    border-radius: 6px;
  }
  .link-btn:hover {
    background: var(--accent-soft);
  }

  .empty-row {
    padding: 14px 12px;
    font-size: 12px;
    color: var(--text-3);
    text-align: center;
  }

  .folder-row {
    display: flex;
    align-items: center;
    gap: 9px;
    padding: 8px 11px;
  }

  .folder-icon {
    width: 26px;
    height: 26px;
    border-radius: 7px;
    background: var(--accent-soft);
    color: var(--accent);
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
    font-size: 12px;
    font-weight: 500;
    color: var(--text-1);
  }

  .folder-path {
    font-size: 10.5px;
    color: var(--text-3);
  }

  .del-btn {
    width: 24px;
    height: 24px;
    border-radius: 6px;
    color: var(--text-3);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .del-btn:hover {
    background: var(--err-soft);
    color: var(--err);
  }

  .manual-footer {
    padding: 7px 11px;
  }

  .manual-toggle {
    width: 100%;
    text-align: left;
    font-size: 11.5px;
    color: var(--text-2);
    padding: 2px 0;
  }
  .manual-toggle:hover {
    color: var(--accent);
  }

  .manual-row {
    display: flex;
    gap: 6px;
    align-items: center;
  }

  .setting-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 10px 12px;
  }

  .setting-text {
    flex: 1;
    min-width: 0;
  }

  .setting-label {
    font-size: 12.5px;
    font-weight: 500;
    color: var(--text-1);
  }

  .setting-desc {
    font-size: 11px;
    color: var(--text-3);
    margin-top: 2px;
    line-height: 1.38;
  }

  .perm-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 8px 12px;
  }

  .perm-pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 11px;
    font-weight: 500;
    padding: 3px 8px;
    border-radius: 99px;
    background: var(--surface);
    color: var(--text-2);
  }
  .perm-pill.ok {
    background: var(--ok-soft);
    color: var(--ok);
  }
  .perm-pill.warn {
    background: var(--warn-soft);
    color: var(--warn);
  }

  .queue-seg {
    width: 170px;
    flex-shrink: 0;
  }

  .stat-grid {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 6px;
  }

  .stat-cell {
    background: var(--surface);
    border-radius: var(--radius-sm);
    padding: 7px 8px;
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .stat-label {
    font-size: 10px;
    color: var(--text-3);
  }

  .stat-val {
    font-size: 12px;
    font-weight: 600;
    color: var(--text-1);
  }

  .diag-toast {
    font-size: 10.5px;
    color: var(--ok);
    background: var(--ok-soft);
    padding: 5px 8px;
    border-radius: 6px;
  }

  .sys-footer {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding-top: 2px;
  }

  .sys-right {
    display: flex;
    gap: 6px;
  }
</style>
