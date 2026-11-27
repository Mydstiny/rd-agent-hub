<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import type { HubSnapshotDto, QrPairDto } from '../lib/types';
  import EngineBadge from './EngineBadge.svelte';
  import Icon from './Icons.svelte';

  let {
    dict,
    snapshot,
    qrPair = null,
    copiedLink,
    onPickFolder,
    onAddRoot,
    onRemoveRoot,
    onRefreshQr,
    onCopyLink,
    onComplete,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    qrPair?: QrPairDto | null;
    copiedLink: boolean;
    onPickFolder: () => void;
    onAddRoot: (path: string) => void;
    onRemoveRoot: (path: string) => void;
    onRefreshQr: () => void;
    onCopyLink: () => void;
    onComplete: () => void;
  } = $props();

  let step = $state<1 | 2 | 3 | 4>(1);

  function goNext() {
    if (step === 1) step = 2;
    else if (step === 2) step = 3;
    else if (step === 3) {
      if (snapshot.roots.length === 0) return;
      step = 4;
      if (!qrPair) onRefreshQr();
    } else {
      onComplete();
    }
  }

  function goBack() {
    if (step === 2) step = 1;
    else if (step === 3) step = 2;
    else if (step === 4) step = 3;
  }

  function compactPath(p: string): string {
    return p
      .replace(/^\/Users\/[^/]+/, '~')
      .replace(/^\/home\/[^/]+/, '~')
      .replace(/^[A-Za-z]:\\Users\\[^\\]+/, '~');
  }
</script>

<div class="onb-wrap">
  <div class="onb-head">
    <div class="step-dots" aria-label={`Step ${step} of 4`}>
      {#each [1, 2, 3, 4] as s}
        <span class="step-dot" class:active={s === step} class:done={s < step}></span>
      {/each}
    </div>
    <button type="button" class="skip-btn" onclick={onComplete}>
      {dict.onbSkip}
    </button>
  </div>

  <div class="onb-body" data-step={step}>
    {#if step === 1}
      <div class="hero-emblem">
        <span class="emblem-glyph mono">&gt;_</span>
      </div>
      <h1 class="onb-title">{dict.onb1Title}</h1>
      <p class="onb-desc">{dict.onb1Body}</p>
      <div class="trust-card">
        <Icon name="shield" size={16} />
        <span>{dict.lanNote}</span>
      </div>
    {:else if step === 2}
      <h2 class="onb-title">{dict.onb2Title}</h2>
      <p class="onb-desc">{dict.onb2Body}</p>
      <div class="group-card onb-list">
        {#each snapshot.engines as eng, idx (eng.id)}
          {#if idx > 0}
            <div class="group-divider"></div>
          {/if}
          <div class="onb-row">
            <EngineBadge engineId={eng.id} size={28} dimmed={!eng.installed} />
            <div class="onb-row-text">
              <div class="onb-row-name">{eng.displayName}</div>
              <div class="onb-row-sub mono">
                {eng.installed ? (eng.version ?? dict.engineReady) : dict.engineMissing}
              </div>
            </div>
            <span class="onb-pill" class:ok={eng.installed}>
              {eng.installed ? dict.engineReady : dict.engineMissing}
            </span>
          </div>
        {/each}
      </div>
    {:else if step === 3}
      <h2 class="onb-title">{dict.onb3Title}</h2>
      <p class="onb-desc">{dict.onb3Body}</p>
      <div class="group-card onb-list">
        {#if snapshot.roots.length === 0}
          <div class="onb-empty">{dict.rootsEmpty}</div>
        {:else}
          {#each snapshot.roots as root, idx (root)}
            {#if idx > 0}
              <div class="group-divider"></div>
            {/if}
            <div class="onb-row">
              <Icon name="folder" size={15} />
              <span class="mono truncate flex-1" style="font-size: 11.5px;">{compactPath(root)}</span>
              <button type="button" class="rm-btn" onclick={() => onRemoveRoot(root)}>
                <Icon name="x" size={12} />
              </button>
            </div>
          {/each}
        {/if}
      </div>
      <button type="button" class="btn accent-soft lg full" onclick={onPickFolder}>
        <Icon name="plus" size={14} />
        {dict.addFolder}
      </button>
      {#if snapshot.suggestedRoots.length > 0}
        <div class="suggested-wrap">
          <div class="suggested-label">{dict.onbSuggestedDirs}</div>
          <div class="suggested-chips">
            {#each snapshot.suggestedRoots as dir (dir)}
              <button
                type="button"
                class="suggested-chip mono"
                onclick={() => onAddRoot(dir)}
              >
                <Icon name="plus" size={11} />
                <span class="truncate">{compactPath(dir)}</span>
              </button>
            {/each}
          </div>
        </div>
      {/if}
      {#if snapshot.roots.length === 0}
        <div class="need-root-hint">{dict.onbNeedRoot}</div>
      {/if}
    {:else}
      <h2 class="onb-title">{dict.onb4Title}</h2>
      <p class="onb-desc">{dict.onb4Body}</p>
      <div class="onb-qr-wrap">
        {#if qrPair}
          <div class="onb-qr-frame">
            {@html qrPair.svgQr}
          </div>
        {:else}
          <div class="onb-qr-placeholder">
            <Icon name="qr" size={32} />
          </div>
        {/if}
      </div>
      <button type="button" class="btn ghost full" onclick={onCopyLink} disabled={!qrPair}>
        <Icon name={copiedLink ? 'check' : 'copy'} size={13} />
        {copiedLink ? dict.copied : dict.copyLink}
      </button>
    {/if}
  </div>

  <div class="onb-foot">
    {#if step > 1}
      <button type="button" class="btn ghost lg" onclick={goBack}>
        {dict.onbBack}
      </button>
    {/if}
    <button
      type="button"
      class="btn accent lg flex-1"
      disabled={step === 3 && snapshot.roots.length === 0}
      onclick={goNext}
    >
      {step === 4 ? dict.onbDone : dict.onbNext}
    </button>
  </div>
</div>

<style>
  .onb-wrap {
    flex: 1;
    display: flex;
    flex-direction: column;
    padding: 16px;
    gap: 14px;
    overflow: hidden;
  }

  .onb-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }

  .step-dots {
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .step-dot {
    height: 6px;
    width: 6px;
    border-radius: 99px;
    background: var(--border-strong);
    transition: width 240ms var(--ease-spring), background-color 200ms ease;
  }
  .step-dot.active {
    width: 22px;
    background: var(--accent);
  }
  .step-dot.done {
    background: var(--ok);
  }

  .skip-btn {
    font-size: 11.5px;
    color: var(--text-3);
    padding: 3px 6px;
    border-radius: 6px;
  }
  .skip-btn:hover {
    color: var(--text-1);
    background: var(--surface);
  }

  .onb-body {
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 12px;
    overflow-y: auto;
    animation: tabEnter 220ms var(--ease-spring);
  }

  .hero-emblem {
    width: 64px;
    height: 64px;
    border-radius: 18px;
    background: var(--primary-bg);
    color: var(--primary-fg);
    display: flex;
    align-items: center;
    justify-content: center;
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.14);
    margin-bottom: 4px;
  }

  .emblem-glyph {
    font-size: 26px;
    font-weight: 700;
    letter-spacing: -0.05em;
  }

  .onb-title {
    font-size: 16px;
    font-weight: 700;
    color: var(--text-1);
    text-align: center;
    line-height: 1.3;
  }

  .onb-desc {
    font-size: 12px;
    color: var(--text-2);
    text-align: center;
    line-height: 1.5;
    max-width: 320px;
  }

  .trust-card {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 10px 12px;
    border-radius: var(--radius-md);
    background: var(--card);
    border: 0.5px solid var(--border);
    font-size: 11.5px;
    color: var(--text-2);
    width: 100%;
    margin-top: 6px;
  }

  .onb-list {
    width: 100%;
  }

  .onb-row {
    display: flex;
    align-items: center;
    gap: 9px;
    padding: 8px 11px;
  }

  .onb-row-text {
    flex: 1;
    min-width: 0;
  }

  .onb-row-name {
    font-size: 12.5px;
    font-weight: 600;
  }

  .onb-row-sub {
    font-size: 10.5px;
    color: var(--text-3);
  }

  .onb-pill {
    font-size: 10.5px;
    padding: 2px 7px;
    border-radius: 99px;
    background: var(--surface);
    color: var(--text-3);
  }
  .onb-pill.ok {
    background: var(--ok-soft);
    color: var(--ok);
    font-weight: 600;
  }

  .onb-empty {
    padding: 16px;
    text-align: center;
    font-size: 12px;
    color: var(--text-3);
  }

  .rm-btn {
    width: 22px;
    height: 22px;
    border-radius: 6px;
    color: var(--text-3);
    display: inline-flex;
    align-items: center;
    justify-content: center;
  }
  .rm-btn:hover {
    background: var(--err-soft);
    color: var(--err);
  }

  .onb-qr-wrap {
    display: flex;
    justify-content: center;
  }

  .onb-qr-frame {
    width: 184px;
    height: 184px;
    padding: 10px;
    border-radius: 14px;
    background: #ffffff;
    box-shadow: 0 6px 20px rgba(0, 0, 0, 0.08);
  }
  .onb-qr-frame :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
  }

  .onb-qr-placeholder {
    width: 184px;
    height: 184px;
    border-radius: 14px;
    background: var(--surface);
    display: flex;
    align-items: center;
    justify-content: center;
    color: var(--text-3);
  }

  .onb-foot {
    display: flex;
    gap: 8px;
  }

  .suggested-wrap {
    width: 100%;
    display: flex;
    flex-direction: column;
    gap: 5px;
  }
  .suggested-label {
    font-size: 10.5px;
    color: var(--text-3);
    font-weight: 500;
  }
  .suggested-chips {
    display: flex;
    flex-wrap: wrap;
    gap: 5px;
  }
  .suggested-chip {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    height: 24px;
    max-width: 100%;
    padding: 0 8px;
    border-radius: 7px;
    background: var(--surface);
    border: 0.5px solid var(--border);
    font-size: 11px;
    color: var(--text-2);
  }
  .suggested-chip:hover {
    background: var(--accent-soft);
    color: var(--accent);
    border-color: var(--accent-border);
  }
  .need-root-hint {
    font-size: 11px;
    color: var(--warn);
    text-align: center;
  }

  .flex-1 {
    flex: 1;
  }
</style>
