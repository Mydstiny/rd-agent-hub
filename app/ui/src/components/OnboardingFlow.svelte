<script lang="ts">
  import type { TransitionConfig } from 'svelte/transition';
  import { fmt, type Dict } from '../lib/i18n';
  import { DUR, EASE, fadeQuick, reducedMotion, rise } from '../lib/motion';
  import type { HubSnapshotDto, QrPairDto } from '../lib/types';
  import EngineBadge from './EngineBadge.svelte';
  import Icon from './Icons.svelte';
  import Toggle from './Toggle.svelte';

  let {
    dict,
    snapshot,
    qrPair = null,
    copiedLink,
    busyAction,
    onPickFolder,
    onAddRoot,
    onRemoveRoot,
    onRefreshQr,
    onCopyLink,
    onToggleAutostart,
    onComplete,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    qrPair?: QrPairDto | null;
    copiedLink: boolean;
    busyAction: string | null;
    onPickFolder: () => void;
    onAddRoot: (path: string) => void;
    onRemoveRoot: (path: string) => void;
    onRefreshQr: () => void;
    onCopyLink: () => void;
    onToggleAutostart?: (enabled: boolean) => void;
    onComplete: () => void;
  } = $props();

  let step = $state<1 | 2 | 3 | 4>(1);
  /** 1 = forward, -1 = back; drives which side the step content enters from. */
  let stepDir = $state<1 | -1>(1);

  /** New step enters 24px from the direction of travel (250ms); old leaves 12px the other way. */
  function stepIn(_node: Element): TransitionConfig {
    if (reducedMotion()) return { duration: DUR.reduced, css: (t) => `opacity: ${t}` };
    const dx = 24 * stepDir;
    return {
      duration: 250,
      delay: 60,
      easing: EASE.out,
      css: (t, u) => `opacity: ${t}; transform: translateX(${u * dx}px)`,
    };
  }
  function stepOut(_node: Element): TransitionConfig {
    if (reducedMotion()) return { duration: DUR.reduced, css: (t) => `opacity: ${t}` };
    const dx = -12 * stepDir;
    return {
      duration: DUR.quick,
      easing: EASE.in,
      css: (t, u) => `opacity: ${t}; transform: translateX(${u * dx}px)`,
    };
  }

  function goNext() {
    stepDir = 1;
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
    stepDir = -1;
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
    <div class="step-dots" role="img" aria-label={fmt(dict.onbStep, { n: step })}>
      {#each [1, 2, 3, 4] as s (s)}
        <span class="step-dot" class:active={s === step} class:done={s < step}></span>
      {/each}
    </div>
    <button type="button" class="skip-btn" onclick={onComplete}>
      {dict.onbSkip}
    </button>
  </div>

  <div class="onb-stage">
    {#key step}
      <div class="onb-body" data-step={step} in:stepIn out:stepOut>
        {#if step === 1}
          <div class="hero-emblem" aria-hidden="true">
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
              <div class="onb-row" class:divided={idx > 0} in:rise|global={{ delay: 120 + idx * 80 }}>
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
                <div class="onb-row" class:divided={idx > 0} in:fadeQuick>
                  <Icon name="folder" size={15} />
                  <span class="mono truncate flex-1 root-path">{compactPath(root)}</span>
                  <button
                    type="button"
                    class="rm-btn"
                    title={dict.removeRoot}
                    aria-label={`${dict.removeRoot} · ${compactPath(root)}`}
                    onclick={() => onRemoveRoot(root)}
                  >
                    <Icon name="x" size={12} />
                  </button>
                </div>
              {/each}
            {/if}
          </div>
          <button
            type="button"
            class="btn ghost lg full"
            class:busy={busyAction === 'pick-folder'}
            onclick={onPickFolder}
          >
            <span class="btn-label"><Icon name="plus" size={14} /> {dict.addFolder}</span>
            {#if busyAction === 'pick-folder'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
          </button>
          {#if snapshot.suggestedRoots.length > 0}
            <div class="suggested-wrap">
              <div class="suggested-label">{dict.onbSuggestedDirs}</div>
              <div class="suggested-chips">
                {#each snapshot.suggestedRoots as dir (dir)}
                  <button
                    type="button"
                    class="suggested-chip mono press-sm"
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
              <div class="onb-qr-frame" in:fadeQuick={{ duration: DUR.std }}>
                {@html qrPair.svgQr}
              </div>
            {:else}
              <div class="onb-qr-placeholder" role="status" aria-busy="true">
                <div class="onb-qr-block skeleton"></div>
                <span class="onb-qr-text">{dict.qrGenerating}</span>
              </div>
            {/if}
          </div>
          <button type="button" class="btn ghost full" onclick={onCopyLink} disabled={!qrPair}>
            {#key copiedLink}
              <span class="btn-label" in:fadeQuick={{ duration: 120 }}>
                <Icon name={copiedLink ? 'check' : 'copy'} size={13} />
                {copiedLink ? dict.copied : dict.copyLink}
              </span>
            {/key}
          </button>
          {#if onToggleAutostart}
            <div class="onb-autostart-card">
              <div class="onb-autostart-text">
                <div class="onb-autostart-title">{dict.onbAutostartTitle}</div>
                <div class="onb-autostart-desc">{dict.onbAutostartDesc}</div>
              </div>
              <Toggle
                checked={snapshot.autostartEnabled}
                ariaLabel={dict.onbAutostartTitle}
                onchange={(next) => onToggleAutostart(next)}
              />
            </div>
          {/if}
        {/if}
      </div>
    {/key}
  </div>

  <div class="onb-foot">
    {#if step > 1}
      <button type="button" class="btn ghost lg" onclick={goBack}>
        {dict.onbBack}
      </button>
    {/if}
    <button
      type="button"
      class="btn primary lg flex-1"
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
    min-height: 0;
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

  /* Neutral progress: current step is a text-colour capsule, done steps are muted. */
  .step-dot {
    height: 6px;
    width: 6px;
    border-radius: var(--radius-full);
    background: var(--border-strong);
    transition:
      width var(--dur-std) var(--ease-out),
      background-color var(--dur-std) var(--ease-std);
  }
  .step-dot.active {
    width: 22px;
    background: var(--text-1);
  }
  .step-dot.done {
    background: var(--text-3);
  }

  .skip-btn {
    min-height: 24px;
    font-size: var(--fs-footnote);
    color: var(--text-3);
    padding: 0 8px;
    border-radius: 6px;
  }
  .skip-btn:hover {
    color: var(--text-1);
    background: var(--hover-overlay);
  }

  /* Steps overlap in a fixed stage so entering/leaving content never pushes the footer. */
  .onb-stage {
    position: relative;
    flex: 1;
    min-height: 0;
  }

  .onb-body {
    position: absolute;
    inset: 0;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 12px;
    overflow-y: auto;
  }
  /* Centred when it fits, top-aligned and scrollable when it does not. */
  .onb-body > :global(:first-child) {
    margin-top: auto;
  }
  .onb-body > :global(:last-child) {
    margin-bottom: auto;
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
    margin-bottom: 4px;
  }

  .emblem-glyph {
    font-size: 26px;
    font-weight: 700;
    letter-spacing: -0.05em;
  }

  .onb-title {
    font-size: var(--fs-display);
    font-weight: 700;
    color: var(--text-1);
    text-align: center;
    line-height: 1.3;
  }

  .onb-desc {
    font-size: var(--fs-body);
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
    font-size: var(--fs-footnote);
    color: var(--text-2);
    width: 100%;
    margin-top: 6px;
  }

  .onb-list {
    width: 100%;
    flex-shrink: 0;
  }

  .onb-row {
    position: relative;
    display: flex;
    align-items: center;
    gap: 9px;
    padding: 8px 11px;
  }
  .onb-row.divided::before {
    content: '';
    position: absolute;
    top: 0;
    left: 12px;
    right: 0;
    height: 0.5px;
    background: var(--divider);
  }

  .onb-row-text {
    flex: 1;
    min-width: 0;
  }

  .onb-row-name {
    font-size: var(--fs-callout);
    font-weight: 600;
  }

  .onb-row-sub {
    font-size: var(--fs-micro);
    color: var(--text-3);
  }

  .root-path {
    font-size: var(--fs-footnote);
  }

  .onb-pill {
    font-size: var(--fs-micro);
    padding: 2px 7px;
    border-radius: var(--radius-full);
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
    font-size: var(--fs-body);
    color: var(--text-3);
  }

  .rm-btn {
    width: 24px;
    height: 24px;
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
    border-radius: var(--radius-shell);
    background: #ffffff;
    box-shadow: var(--shadow-qr);
  }
  .onb-qr-frame :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
  }

  .onb-qr-placeholder {
    width: 184px;
    height: 184px;
    border-radius: var(--radius-shell);
    border: 0.5px solid var(--border);
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 10px;
  }
  .onb-qr-block {
    width: 120px;
    height: 120px;
    border-radius: var(--radius-md);
  }
  .onb-qr-text {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }

  .btn-label {
    display: inline-flex;
    align-items: center;
    gap: 6px;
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
    font-size: var(--fs-micro);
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
    border-radius: var(--radius-sm);
    background: var(--surface);
    border: 0.5px solid var(--border);
    font-size: var(--fs-caption);
    color: var(--text-2);
  }
  .suggested-chip:hover {
    background: var(--surface-hover);
    color: var(--text-1);
  }
  .need-root-hint {
    font-size: var(--fs-caption);
    color: var(--warn);
    text-align: center;
  }

  .onb-autostart-card {
    width: 100%;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 9px 11px;
    border-radius: var(--radius-md);
    background: var(--card);
    border: 0.5px solid var(--border);
    box-shadow: var(--card-shadow);
  }
  .onb-autostart-text {
    flex: 1;
    min-width: 0;
    text-align: left;
  }
  .onb-autostart-title {
    font-size: var(--fs-body);
    font-weight: 600;
    color: var(--text-1);
  }
  .onb-autostart-desc {
    font-size: var(--fs-micro);
    color: var(--text-3);
    margin-top: 1px;
    line-height: 1.35;
  }

  .flex-1 {
    flex: 1;
  }
</style>
