<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import type { HubSnapshotDto, PairAddress, QrPairDto } from '../lib/types';
  import Icon from './Icons.svelte';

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
    onRefreshQr: () => void;
    onCopyLink: () => void;
    copiedLink: boolean;
  } = $props();

  const TOTAL_TTL_SECS = 120;
  const RING_R = 9;
  const RING_C = 2 * Math.PI * RING_R;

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

  function formatMmSs(secs: number): string {
    const m = Math.floor(secs / 60);
    const s = secs % 60;
    return `${m}:${s.toString().padStart(2, '0')}`;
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
      <div>
        <h2 class="qr-title">{dict.qrTitle}</h2>
        <p class="qr-hint">{dict.qrHint}</p>
      </div>
    </div>

    <div class="qr-stage">
      {#if qrPair}
        <div class="qr-frame" class:expired>
          <div class="qr-svg">
            {@html qrPair.svgQr}
          </div>
          {#if expired}
            <div class="expired-scrim">
              <span>{dict.qrExpired}</span>
              <button type="button" class="btn accent sm" onclick={onRefreshQr}>
                <Icon name="refresh" size={12} />
                {dict.qrRefresh}
              </button>
            </div>
          {/if}
        </div>
      {:else}
        <div class="qr-skeleton">
          <Icon name="qr" size={32} />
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
        <span class="mono tnum ring-text" class:expired>
          {#if expired}
            {dict.qrExpired}
          {:else}
            {dict.qrValidFor} {formatMmSs(remainingSecs)}
          {/if}
        </span>
      </div>

      <button
        type="button"
        class="btn ghost sm"
        disabled={busyAction === 'qr'}
        onclick={onRefreshQr}
      >
        <Icon name="refresh" size={12} className={busyAction === 'qr' ? 'spin' : ''} />
        {dict.qrRefresh}
      </button>
    </div>

    <button
      type="button"
      class="btn lg full"
      class:primary={!copiedLink}
      class:copied-btn={copiedLink}
      disabled={!qrPair || expired}
      onclick={onCopyLink}
    >
      <Icon name={copiedLink ? 'check' : 'copy'} size={13.5} />
      {copiedLink ? dict.copied : dict.copyLink}
    </button>
  </section>

  <!-- Embedded Reachable Endpoints -->
  {#if snapshot.addresses.length > 0}
    <section class="section">
      <div class="section-head">
        <span class="section-title">{dict.networkReachable}</span>
        <span class="mono subtle" style="font-size: 10.5px;">:{snapshot.port}</span>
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
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 12px;
    box-shadow: 0 1px 3px rgba(0, 0, 0, 0.03);
  }

  .qr-title {
    font-size: 14px;
    font-weight: 600;
    color: var(--text-1);
    text-align: center;
  }

  .qr-hint {
    font-size: 11.5px;
    color: var(--text-2);
    text-align: center;
    margin-top: 3px;
    line-height: 1.45;
  }

  .qr-stage {
    display: flex;
    justify-content: center;
    padding: 2px 0;
  }

  .qr-frame {
    position: relative;
    width: 196px;
    height: 196px;
    padding: 10px;
    border-radius: 14px;
    background: #ffffff;
    box-shadow:
      0 6px 20px rgba(0, 0, 0, 0.08),
      0 0 0 0.5px rgba(0, 0, 0, 0.06);
    overflow: hidden;
    transition: opacity 200ms var(--ease-fast);
  }

  .qr-svg {
    width: 100%;
    height: 100%;
    display: flex;
    align-items: center;
    justify-content: center;
  }
  .qr-svg :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
    border-radius: 4px;
  }

  .qr-frame.expired .qr-svg {
    opacity: 0.18;
    filter: blur(2px);
  }

  .expired-scrim {
    position: absolute;
    inset: 0;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 8px;
    background: rgba(255, 255, 255, 0.72);
    color: #16171b;
    font-size: 12px;
    font-weight: 600;
  }

  .qr-skeleton {
    width: 196px;
    height: 196px;
    border-radius: 14px;
    background: var(--surface);
    display: flex;
    align-items: center;
    justify-content: center;
    color: var(--text-3);
  }

  .qr-meta-bar {
    display: flex;
    align-items: center;
    justify-content: space-between;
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
  .ring-fg {
    fill: none;
    stroke: var(--accent);
    stroke-width: 2.2;
    stroke-linecap: round;
    transition: stroke-dashoffset 800ms linear, stroke 200ms ease;
  }
  .ring-fg.warn {
    stroke: var(--warn);
  }

  .ring-text {
    font-size: 11.5px;
    color: var(--text-2);
    font-weight: 500;
  }
  .ring-text.expired {
    color: var(--err);
  }

  .copied-btn {
    background: var(--ok);
    color: #ffffff;
  }

  .addr-grid {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .addr-chip {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 5px 9px;
    border-radius: 8px;
    background: var(--card);
    border: 0.5px solid var(--border);
    font-size: 11px;
    color: var(--text-2);
  }
  .addr-chip.mesh {
    background: var(--accent-soft);
    border-color: var(--accent-border);
    color: var(--accent);
  }
  .addr-tag {
    font-weight: 600;
  }
  .addr-val {
    font-size: 11px;
  }

  .security-foot {
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    padding: 4px 8px;
    font-size: 11px;
    color: var(--text-3);
    text-align: center;
  }
</style>
