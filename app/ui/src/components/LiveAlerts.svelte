<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import { expand } from '../lib/motion';
  import type { PendingSasDto, PendingTextBindingDto } from '../lib/types';
  import Icon from './Icons.svelte';

  let {
    dict,
    pendingSas = null,
    pendingTextBindings = [],
    nowMs,
    busyAction,
    onApproveSas,
    onDenySas,
    onApproveTextBinding,
    onDenyTextBinding,
  }: {
    dict: Dict;
    pendingSas?: PendingSasDto | null;
    pendingTextBindings: PendingTextBindingDto[];
    nowMs: number;
    busyAction: string | null;
    onApproveSas: (pairId: string) => void;
    onDenySas: (pairId: string) => void;
    onApproveTextBinding: (bindingId: string, candidateIndex: number) => void;
    onDenyTextBinding: (bindingId: string) => void;
  } = $props();

  /** `.content` gap, cancelled while a card expands so neighbours slide instead of jumping. */
  const GAP = 12;

  let selectedCandidateByBinding = $state<Record<string, number>>({});

  let sasBusy = $derived(busyAction === 'sas-ok' || busyAction === 'sas-deny');

  function formatSas(code: string | null | undefined): string {
    if (!code) return '··· ···';
    const clean = code.replace(/\s+/g, '');
    return clean.length === 6 ? `${clean.slice(0, 3)} ${clean.slice(3)}` : clean;
  }

  function formatCountdown(expiresAtMs: number): string {
    const secs = Math.max(0, Math.ceil((expiresAtMs - nowMs) / 1000));
    const m = Math.floor(secs / 60);
    const s = secs % 60;
    return `${m}:${s.toString().padStart(2, '0')}`;
  }

  function sasProgress(expiresAtMs: number): number {
    const secs = Math.max(0, (expiresAtMs - nowMs) / 1000);
    return Math.min(1, Math.max(0, secs / 120));
  }
</script>

{#if pendingSas}
  <section class="alert-card sas" role="alert" transition:expand={{ gap: GAP }}>
    <div class="alert-top">
      <div class="alert-title-row">
        <span class="alert-icon accent">
          <Icon name="shield" size={14} />
        </span>
        <div class="alert-head-text">
          <div class="alert-title">{dict.pendingSasTitle}</div>
          <div class="alert-sub truncate">{pendingSas.deviceName}</div>
        </div>
      </div>
      <span class="countdown-pill mono">{formatCountdown(pendingSas.expiresAtMs)}</span>
    </div>

    <div class="sas-box">
      <div class="sas-digits mono">{formatSas(pendingSas.sas)}</div>
      <div class="sas-desc">{pendingSas.sas ? dict.pendingSasDesc : dict.pendingSasWaiting}</div>
      <div class="sas-track">
        <div
          class="sas-fill"
          style={`transform: scaleX(${sasProgress(pendingSas.expiresAtMs)})`}
        ></div>
      </div>
    </div>

    <div class="alert-actions">
      <button
        type="button"
        class="btn ghost flex-1"
        class:busy={busyAction === 'sas-deny'}
        disabled={sasBusy && busyAction !== 'sas-deny'}
        onclick={() => onDenySas(pendingSas.pairId)}
      >
        <span>{dict.deny}</span>
        {#if busyAction === 'sas-deny'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
      </button>
      <button
        type="button"
        class="btn accent flex-1"
        class:busy={busyAction === 'sas-ok'}
        disabled={!pendingSas.sas || (sasBusy && busyAction !== 'sas-ok')}
        onclick={() => onApproveSas(pendingSas.pairId)}
      >
        <span class="btn-label"><Icon name="check" size={13} /> {dict.allowPair}</span>
        {#if busyAction === 'sas-ok'}<span class="btn-spinner" aria-hidden="true"></span>{/if}
      </button>
    </div>
  </section>
{/if}

{#each pendingTextBindings as req (req.bindingId)}
  {@const okKey = `th-ok-${req.bindingId}`}
  {@const denyKey = `th-deny-${req.bindingId}`}
  {@const busy = busyAction === okKey || busyAction === denyKey}
  <section class="alert-card warn" aria-live="polite" transition:expand={{ gap: GAP }}>
    <div class="alert-top">
      <div class="alert-title-row">
        <span class="alert-icon warn">
          <Icon name="accessibility" size={14} />
        </span>
        <div class="alert-head-text">
          <div class="alert-title">{dict.pendingTextTitle}</div>
          <div class="alert-sub truncate">
            {req.deviceName} · {req.protocol.toUpperCase()} ({req.frameWidth}×{req.frameHeight})
          </div>
        </div>
      </div>
    </div>

    <p class="alert-body">{dict.pendingTextDesc}</p>

    {#if req.candidates.length > 1}
      <div class="candidate-list" role="radiogroup">
        {#each req.candidates as cand, idx (idx)}
          {@const selected = (selectedCandidateByBinding[req.bindingId] ?? 0) === idx}
          <button
            type="button"
            class="candidate-pill"
            class:selected
            role="radio"
            aria-checked={selected}
            onclick={() => {
              selectedCandidateByBinding = { ...selectedCandidateByBinding, [req.bindingId]: idx };
            }}
          >
            <span class="truncate">{cand.label}</span>
            <span class="mono subtle">{cand.pixelsWidth}×{cand.pixelsHeight}</span>
          </button>
        {/each}
      </div>
    {/if}

    <div class="alert-actions">
      <button
        type="button"
        class="btn ghost flex-1"
        class:busy={busyAction === denyKey}
        disabled={busy && busyAction !== denyKey}
        onclick={() => onDenyTextBinding(req.bindingId)}
      >
        <span>{dict.deny}</span>
        {#if busyAction === denyKey}<span class="btn-spinner" aria-hidden="true"></span>{/if}
      </button>
      <button
        type="button"
        class="btn primary flex-1"
        class:busy={busyAction === okKey}
        disabled={busy && busyAction !== okKey}
        onclick={() =>
          onApproveTextBinding(req.bindingId, selectedCandidateByBinding[req.bindingId] ?? 0)}
      >
        <span class="btn-label"><Icon name="check" size={13} /> {dict.allow}</span>
        {#if busyAction === okKey}<span class="btn-spinner" aria-hidden="true"></span>{/if}
      </button>
    </div>
  </section>
{/each}

<style>
  .alert-card {
    background: color-mix(in srgb, var(--card-solid) 78%, transparent);
    backdrop-filter: blur(22px) saturate(165%);
    -webkit-backdrop-filter: blur(22px) saturate(165%);
    border: 0.75px solid color-mix(in srgb, var(--border) 130%, var(--accent-border) 35%);
    border-radius: 18px;
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 11px;
    box-shadow: 0 10px 28px color-mix(in srgb, #000 12%, transparent),
      inset 0 0.5px 0 color-mix(in srgb, #fff 36%, transparent);
  }

  .alert-card.warn {
    border-color: color-mix(in srgb, var(--warn) 34%, var(--border));
  }

  .alert-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .alert-title-row {
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
  }

  .alert-icon {
    width: 32px;
    height: 32px;
    border-radius: 999px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }

  .alert-icon.accent {
    background: color-mix(in srgb, var(--accent) 16%, transparent);
    color: var(--accent);
    box-shadow: 0 0 0 1px color-mix(in srgb, var(--accent) 26%, transparent);
  }

  .alert-icon.warn {
    background: color-mix(in srgb, var(--warn) 16%, transparent);
    color: var(--warn);
    box-shadow: 0 0 0 1px color-mix(in srgb, var(--warn) 28%, transparent);
  }

  .alert-head-text {
    min-width: 0;
  }

  .alert-title {
    font-size: var(--fs-callout);
    font-weight: 650;
    letter-spacing: -0.01em;
    color: var(--text-1);
  }

  .alert-sub {
    font-size: var(--fs-caption);
    color: var(--text-2);
  }

  .countdown-pill {
    font-size: var(--fs-caption);
    font-weight: 600;
    color: var(--text-2);
    background: color-mix(in srgb, var(--surface) 88%, transparent);
    border: 0.5px solid var(--border);
    padding: 3px 9px;
    border-radius: var(--radius-full);
    flex-shrink: 0;
  }

  .sas-box {
    background: color-mix(in srgb, var(--surface) 72%, transparent);
    border: 0.5px solid var(--border);
    border-radius: 14px;
    padding: 14px 12px 12px;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 7px;
  }

  .sas-digits {
    font-size: 24px;
    font-weight: 700;
    letter-spacing: 0.16em;
    color: var(--text-1);
    line-height: 1.1;
  }

  .sas-desc {
    font-size: var(--fs-caption);
    color: var(--text-2);
    text-align: center;
  }

  .sas-track {
    width: 100%;
    height: 3.5px;
    border-radius: var(--radius-full);
    background: color-mix(in srgb, var(--border) 120%, transparent);
    overflow: hidden;
    margin-top: 2px;
  }

  /* Countdown: linear and exactly one tick long, so the bar moves continuously. */
  .sas-fill {
    width: 100%;
    height: 100%;
    background: linear-gradient(90deg, #0ea5e9, #3b82f6, #6366f1);
    transform-origin: left center;
    transition: transform var(--dur-tick) linear;
  }

  .alert-body {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    line-height: 1.5;
    margin: 0;
  }

  .candidate-list {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .candidate-pill {
    width: 100%;
    min-height: 34px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 7px 11px;
    border-radius: 12px;
    background: color-mix(in srgb, var(--surface) 78%, transparent);
    border: 1.25px solid transparent;
    font-size: var(--fs-footnote);
    text-align: left;
    transition: background 140ms ease, border-color 140ms ease, transform 120ms ease;
  }
  .candidate-pill:hover {
    background: var(--surface-hover);
  }
  .candidate-pill:active {
    transform: scale(0.985);
  }
  .candidate-pill.selected {
    border-color: var(--text-1);
    color: var(--text-1);
    font-weight: 550;
  }

  .alert-actions {
    display: flex;
    gap: 8px;
  }

  .alert-actions :global(.btn) {
    border-radius: 999px;
    min-height: 34px;
    font-weight: 550;
  }

  .btn-label {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }

  .flex-1 {
    flex: 1;
  }
</style>
