<script lang="ts">
  import { fmt, type Dict } from '../lib/i18n';
  import { DUR, fadeQuick, qrReveal } from '../lib/motion';
  import type { HubSnapshotDto, PairAddress, QrPairDto } from '../lib/types';
  import Icon from './Icons.svelte';
  import RefreshButton from './RefreshButton.svelte';

  let {
    dict,
    snapshot,
    qrPair = null,
    nowMs,
    busyAction,
    onRefreshQr,
    onCopyLink,
    copiedLink,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    qrPair?: QrPairDto | null;
    nowMs: number;
    busyAction: string | null;
    onRefreshQr: () => Promise<boolean>;
    onCopyLink: () => void;
    copiedLink: boolean;
  } = $props();

  const TOTAL_TTL_SECS = 120;
  const RING_R = 9;
  const RING_C = 2 * Math.PI * RING_R;

  let generating = $derived(busyAction === 'qr');
  let remainingSecs = $derived(
    qrPair ? Math.max(0, Math.ceil((qrPair.expiresAtMs - nowMs) / 1000)) : 0,
  );
  let expired = $derived(qrPair !== null && remainingSecs <= 0);
  let ringOffset = $derived(
    RING_C * (1 - Math.min(1, Math.max(0, remainingSecs / TOTAL_TTL_SECS))),
  );
  let primaryAddresses = $derived(
    snapshot.addresses.filter((a) => !a.h.includes(':') && a.t !== 'other'),
  );
  let displayAddresses = $derived(
    primaryAddresses.length > 0 ? primaryAddresses : snapshot.addresses.slice(0, 3),
  );

  /** "1 分 59 秒" / "1m 59s"; under a minute only seconds. */
  function formatDuration(secs: number): string {
    const m = Math.floor(secs / 60);
    const s = secs % 60;
    return m > 0 ? fmt(dict.durMinSec, { m, s }) : fmt(dict.durSec, { s });
  }

  function addrTag(addr: PairAddress): string {
    if (addr.t === 'lan') return dict.networkLan;
    if (addr.t === 'tailscale') return 'Tailscale';
    if (addr.t === 'easytier') return 'EasyTier';
    if (addr.t === 'wireguard') return 'WireGuard';
    return dict.networkOther;
  }

  function isMeshAddr(addr: PairAddress): boolean {
    return addr.t === 'tailscale' || addr.t === 'easytier' || addr.t === 'wireguard';
  }
</script>

<div class="tab-pane">
  <section class="qr-card">
    <div class="qr-header">
      <h2 class="qr-title">{dict.qrTitle}</h2>
      <p class="qr-hint">{dict.qrHint}</p>
    </div>

    <div class="qr-stage">
      {#if qrPair}
        <div class="qr-frame" class:expired in:fadeQuick={{ duration: DUR.std }}>
          {#key qrPair.pairLink}
            <div class="qr-svg" in:qrReveal={{ delay: 60 }}>
              {@html qrPair.svgQr}
            </div>
            <span class="qr-sheen" aria-hidden="true"></span>
          {/key}
          {#if expired}
            <div class="expired-scrim" in:fadeQuick>
              <span>{dict.qrExpired}</span>
              <button
                type="button"
                class="btn primary sm"
                class:busy={generating}
                onclick={onRefreshQr}
              >
                <span class="btn-label"><Icon name="refresh" size={12} /> {dict.qrRegenerate}</span>
                {#if generating}<span class="btn-spinner" aria-hidden="true"></span>{/if}
              </button>
            </div>
          {/if}
        </div>
      {:else}
        <div class="qr-skeleton" role="status" aria-busy="true">
          <div class="qr-skeleton-block skeleton"></div>
          <span class="qr-skeleton-text">{dict.qrGenerating}</span>
        </div>
      {/if}
    </div>

    <div class="qr-meta-bar">
      <div class="ring-status">
        <svg width="22" height="22" viewBox="0 0 22 22" class="ring-svg" aria-hidden="true">
          <circle cx="11" cy="11" r={RING_R} class="ring-bg" />
          <circle
            cx="11"
            cy="11"
            r={RING_R}
            class="ring-fg"
            class:warn={remainingSecs <= 45}
            stroke-dasharray={RING_C}
            stroke-dashoffset={ringOffset}
          />
        </svg>
        <span class="tnum ring-text" class:expired>
          {#if expired}
            {dict.qrExpired}
          {:else if qrPair}
            {dict.qrValidFor} {formatDuration(remainingSecs)}
          {:else}
            {dict.qrGenerating}
          {/if}
        </span>
      </div>

      {#if !expired}
        <div class="qr-refresh" transition:fadeQuick>
          <RefreshButton
            label={dict.qrRefresh}
            doneLabel={dict.qrRefreshDone}
            className="btn ghost sm"
            action={onRefreshQr}
            busy={generating}
          />
        </div>
      {/if}
    </div>

    <button
      type="button"
      class="btn lg full"
      class:primary={!copiedLink}
      class:ok-solid={copiedLink}
      disabled={!qrPair || expired}
      onclick={onCopyLink}
    >
      {#key copiedLink}
        <span class="btn-label" in:fadeQuick={{ duration: 120 }}>
          <Icon name={copiedLink ? 'check' : 'copy'} size={13.5} />
          {copiedLink ? dict.copied : dict.copyLink}
        </span>
      {/key}
    </button>
  </section>

  {#if snapshot.addresses.length > 0}
    <section class="section">
      <div class="section-head">
        <span class="section-title">{dict.networkReachable}</span>
        <span class="mono subtle port-tag">:{snapshot.port}</span>
      </div>
      <div class="addr-grid">
        {#each displayAddresses as addr (addr.t + ':' + addr.h)}
          {@const mesh = isMeshAddr(addr)}
          <div class="addr-chip" class:mesh>
            <Icon name={mesh ? 'network' : 'wifi'} size={12} />
            <span class="addr-tag">{addrTag(addr)}</span>
            <span class="mono addr-val">{addr.h}</span>
          </div>
        {/each}
      </div>
    </section>
  {/if}

  <div class="security-foot">
    <Icon name="shield" size={13} />
    <span>{dict.lanNote}</span>
  </div>
</div>

<style>
  .qr-card {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    box-shadow: var(--card-shadow);
    padding: 16px;
    display: flex;
    flex-direction: column;
    gap: 16px;
  }

  .qr-title {
    font-size: var(--fs-display);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
    text-align: center;
  }

  .qr-hint {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    text-align: center;
    margin: 4px auto 0;
    max-width: 300px;
    line-height: 1.5;
    text-wrap: balance;
  }

  .qr-stage {
    display: flex;
    justify-content: center;
    padding: 2px 0;
  }

  /* The QR frame is the one raised element in the card (stays white for scanners). */
  .qr-frame {
    position: relative;
    width: 196px;
    height: 196px;
    padding: 10px;
    border-radius: var(--radius-shell);
    background: #ffffff;
    box-shadow: var(--shadow-qr);
    overflow: hidden;
  }

  /* One diagonal glint across the fresh code once it has resolved (decorative, non-repeating). */
  .qr-sheen {
    position: absolute;
    inset: 0;
    pointer-events: none;
    background: linear-gradient(
      115deg,
      transparent 30%,
      rgba(255, 255, 255, 0.6) 48%,
      transparent 66%
    );
    mix-blend-mode: screen;
    transform: translateX(-120%);
    animation: qrSheen 900ms var(--ease-out) 520ms both;
  }
  @keyframes qrSheen {
    to {
      transform: translateX(120%);
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .qr-sheen {
      display: none;
    }
  }

  .qr-svg {
    width: 100%;
    height: 100%;
    display: flex;
    align-items: center;
    justify-content: center;
    transition: opacity 200ms var(--ease-std);
  }
  .qr-svg :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
    border-radius: 4px;
  }

  .qr-frame.expired .qr-svg {
    opacity: 0.3;
  }

  .expired-scrim {
    position: absolute;
    inset: 0;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 8px;
    background: var(--scrim);
    color: var(--scrim-text);
    font-size: var(--fs-body);
    font-weight: var(--fw-semibold);
  }

  .qr-skeleton {
    width: 196px;
    height: 196px;
    border-radius: var(--radius-shell);
    border: 0.5px solid var(--border);
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 12px;
  }
  .qr-skeleton-block {
    width: 132px;
    height: 132px;
    border-radius: var(--radius-md);
  }
  .qr-skeleton-text {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }

  .qr-meta-bar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    min-height: 26px;
    padding: 0 2px;
  }

  .ring-status {
    display: inline-flex;
    align-items: center;
    gap: 7px;
  }

  .ring-svg {
    transform: rotate(-90deg);
  }
  .ring-bg {
    fill: none;
    stroke: var(--border-strong);
    stroke-width: 2.2;
  }
  /* Linear and exactly as long as the 1s tick, so the ring never stalls between updates. */
  .ring-fg {
    fill: none;
    stroke: var(--ink);
    stroke-width: 2.2;
    stroke-linecap: round;
    transition:
      stroke-dashoffset var(--dur-tick) linear,
      stroke var(--dur-std) var(--ease-std);
  }
  .ring-fg.warn {
    stroke: var(--text-3);
  }

  .ring-text {
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .ring-text.expired {
    color: var(--err);
  }

  .btn-label {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }

  .port-tag {
    font-size: var(--fs-footnote);
  }

  .addr-grid {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .addr-chip {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    max-width: 100%;
    height: 28px;
    padding: 0 10px;
    border-radius: var(--radius-full);
    background: var(--card);
    border: 0.5px solid var(--border);
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .addr-tag {
    font-weight: var(--fw-medium);
    color: var(--text-1);
    white-space: nowrap;
  }
  .addr-val {
    font-size: var(--fs-footnote);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .security-foot {
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    padding: 0 16px;
    font-size: var(--fs-footnote);
    line-height: 1.45;
    color: var(--text-3);
    text-align: center;
  }
</style>
