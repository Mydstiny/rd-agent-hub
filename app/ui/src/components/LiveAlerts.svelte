<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import type { PendingSasDto, PendingTextBindingDto } from '../lib/types';
  import Icon from './Icons.svelte';

  let {
    dict,
    pendingSas = null,
    pendingTextBindings = [],
    nowMs,
    onApproveSas,
    onDenySas,
    onApproveTextBinding,
    onDenyTextBinding,
  }: {
    dict: Dict;
    pendingSas?: PendingSasDto | null;
    pendingTextBindings: PendingTextBindingDto[];
    nowMs: number;
    onApproveSas: (pairId: string) => void;
    onDenySas: (pairId: string) => void;
    onApproveTextBinding: (bindingId: string, candidateIndex: number) => void;
    onDenyTextBinding: (bindingId: string) => void;
  } = $props();

  let selectedCandidateByBinding = $state<Record<string, number>>({});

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
    return Math.min(100, Math.max(0, (secs / 120) * 100));
  }
</script>

{#if pendingSas}
  <section class="alert-card sas" aria-live="polite">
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
        <div class="sas-fill" style={`width: ${sasProgress(pendingSas.expiresAtMs)}%`}></div>
      </div>
    </div>

    <div class="alert-actions">
      <button
        type="button"
        class="btn ghost flex-1"
        onclick={() => onDenySas(pendingSas.pairId)}
      >
        {dict.deny}
      </button>
      <button
        type="button"
        class="btn accent flex-1"
        disabled={!pendingSas.sas}
        onclick={() => onApproveSas(pendingSas.pairId)}
      >
        <Icon name="check" size={13} />
        {dict.allowPair}
      </button>
    </div>
  </section>
{/if}

{#each pendingTextBindings as req (req.bindingId)}
  <section class="alert-card warn" aria-live="polite">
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
      <div class="candidate-list">
        {#each req.candidates as cand, idx (idx)}
          {@const selected = (selectedCandidateByBinding[req.bindingId] ?? 0) === idx}
          <button
            type="button"
            class="candidate-pill"
            class:selected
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
        onclick={() => onDenyTextBinding(req.bindingId)}
      >
        {dict.deny}
      </button>
      <button
        type="button"
        class="btn primary flex-1"
        onclick={() =>
          onApproveTextBinding(req.bindingId, selectedCandidateByBinding[req.bindingId] ?? 0)}
      >
        <Icon name="check" size={13} />
        {dict.allow}
      </button>
    </div>
  </section>
{/each}

<style>
  .alert-card {
    background: var(--card-solid);
    border: 1px solid var(--accent-border);
    border-radius: var(--radius-card);
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 10px;
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.08);
    animation: cardReveal 220ms var(--ease-spring);
  }

  .alert-card.warn {
    border-color: color-mix(in srgb, var(--warn) 42%, transparent);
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
    gap: 8px;
    min-width: 0;
  }

  .alert-icon {
    width: 28px;
    height: 28px;
    border-radius: 8px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }

  .alert-icon.accent {
    background: var(--accent-soft);
    color: var(--accent);
  }

  .alert-icon.warn {
    background: var(--warn-soft);
    color: var(--warn);
  }

  .alert-head-text {
    min-width: 0;
  }

  .alert-title {
    font-size: 12.5px;
    font-weight: 600;
    color: var(--text-1);
  }

  .alert-sub {
    font-size: 11px;
    color: var(--text-2);
  }

  .countdown-pill {
    font-size: 11px;
    font-weight: 600;
    color: var(--accent);
    background: var(--accent-soft);
    padding: 2px 7px;
    border-radius: 99px;
    flex-shrink: 0;
  }

  .sas-box {
    background: var(--surface);
    border-radius: var(--radius-md);
    padding: 12px 10px 10px;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 6px;
  }

  .sas-digits {
    font-size: 26px;
    font-weight: 700;
    letter-spacing: 0.14em;
    color: var(--text-1);
    line-height: 1.1;
  }

  .sas-desc {
    font-size: 11px;
    color: var(--text-2);
    text-align: center;
  }

  .sas-track {
    width: 100%;
    height: 3px;
    border-radius: 99px;
    background: var(--border);
    overflow: hidden;
    margin-top: 2px;
  }

  .sas-fill {
    height: 100%;
    background: var(--accent);
    border-radius: 99px;
    transition: width 800ms linear;
  }

  .alert-body {
    font-size: 11.5px;
    color: var(--text-2);
    line-height: 1.45;
  }

  .candidate-list {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .candidate-pill {
    width: 100%;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 7px 9px;
    border-radius: var(--radius-sm);
    background: var(--surface);
    border: 1px solid transparent;
    font-size: 11.5px;
    text-align: left;
  }

  .candidate-pill.selected {
    background: var(--accent-soft);
    border-color: var(--accent-border);
    color: var(--accent);
  }

  .alert-actions {
    display: flex;
    gap: 8px;
  }

  .flex-1 {
    flex: 1;
  }
</style>
