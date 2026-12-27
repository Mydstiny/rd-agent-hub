<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import { expand, slideAway } from '../lib/motion';
  import type { ApprovedBindingDto, DeviceRole, HubSnapshotDto, NormMode, PairedDeviceDto } from '../lib/types';
  import Icon from './Icons.svelte';
  import SegmentedControl from './SegmentedControl.svelte';

  let {
    dict,
    snapshot,
    nowMs,
    busyAction,
    onUpdateDevice,
    onRevokeDevice,
    onRevokeBinding,
    onGoPair,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    nowMs: number;
    busyAction: string | null;
    onUpdateDevice: (dev: PairedDeviceDto, role: DeviceRole, cap: string) => void;
    onRevokeDevice: (id: string) => void;
    onRevokeBinding: (bindingId: string) => void;
    onGoPair: () => void;
  } = $props();

  let confirmRemoveId = $state<string | null>(null);
  let confirmFullDeviceId = $state<string | null>(null);

  let roleOptions = $derived([
    { value: 'operator', label: dict.roleOperator },
    { value: 'viewer', label: dict.roleViewer },
  ]);

  let capOptions = $derived([
    { value: 'global', label: dict.capFollowGlobal },
    { value: 'read_only', label: dict.capReadOnly },
    { value: 'ask', label: dict.capAsk },
    { value: 'auto_edit', label: dict.capAutoEdit },
    { value: 'full', label: dict.capFull },
  ]);

  function deviceIcon(kind: PairedDeviceDto['kind']): 'tablet' | 'laptop' | 'phone' {
    if (kind === 'tablet') return 'tablet';
    if (kind === 'pc') return 'laptop';
    return 'phone';
  }

  function formatLastSeen(tsSec: number, online: boolean): string {
    if (online) return dict.deviceOnline;
    if (!tsSec) return dict.deviceOffline;
    const diffMin = Math.max(0, Math.floor((nowMs / 1000 - tsSec) / 60));
    if (diffMin < 1) return dict.lastSeenJustNow;
    if (diffMin < 60) return `${diffMin} ${dict.lastSeenMinsAgo}`;
    const diffH = Math.floor(diffMin / 60);
    if (diffH < 24) return `${diffH} ${dict.lastSeenHoursAgo}`;
    return `${Math.floor(diffH / 24)} ${dict.lastSeenDaysAgo}`;
  }

  function bindingsForDevice(devId: string): ApprovedBindingDto[] {
    return snapshot.texthelper.approvedBindings.filter((b) => b.deviceId === devId);
  }

  function chooseCap(dev: PairedDeviceDto, nextCap: string) {
    if (nextCap === 'full' && dev.cap !== 'full') {
      confirmFullDeviceId = dev.id;
      return;
    }
    confirmFullDeviceId = null;
    onUpdateDevice(dev, dev.role, nextCap);
  }
</script>

<div class="tab-pane">
  {#if snapshot.devices.length === 0}
    <div class="empty-card">
      <span class="empty-icon">
        <Icon name="tablet" size={24} />
      </span>
      <div class="empty-title">{dict.devicesEmpty}</div>
      <div class="empty-hint">{dict.devicesEmptyHint}</div>
      <button type="button" class="btn accent sm" onclick={onGoPair}>
        <Icon name="qr" size={12.5} />
        {dict.pairCta}
      </button>
    </div>
  {:else}
    {#each snapshot.devices as dev (dev.id)}
      {@const bindings = bindingsForDevice(dev.id)}
      {@const currentCap = dev.cap ?? 'global'}
      {@const removing = busyAction === `rm-${dev.id}`}
      <article class="device-card" out:slideAway={{ gap: 12 }}>
        <div class="dev-head">
          <div class="dev-icon-wrap" class:online={dev.online}>
            <Icon name={deviceIcon(dev.kind)} size={16} />
          </div>
          <div class="dev-meta">
            <div class="dev-name-row">
              <span class="dev-name truncate">{dev.name}</span>
              <span class="status-pill" class:online={dev.online}>
                <span class="dot"></span>
                {formatLastSeen(dev.lastSeenAt, dev.online)}
              </span>
            </div>
            <div class="dev-id mono subtle">{dev.id.slice(0, 12)}</div>
          </div>
        </div>

        <div class="control-row">
          <span class="ctrl-label">{dict.roleLabel}</span>
          <div class="ctrl-seg">
            <SegmentedControl
              options={roleOptions}
              value={dev.role}
              compact={true}
              ariaLabel={dict.roleLabel}
              keyboardSelects={false}
              onchange={(val) => onUpdateDevice(dev, val as DeviceRole, currentCap)}
            />
          </div>
        </div>

        <div class="cap-block">
          <span class="ctrl-label">{dict.capLabel}</span>
          <div class="cap-pills" role="radiogroup" aria-label={dict.capLabel}>
            {#each capOptions as opt (opt.value)}
              <button
                type="button"
                class="cap-pill press-sm"
                class:active={currentCap === opt.value}
                class:warn={opt.value === 'full' && currentCap === 'full'}
                role="radio"
                aria-checked={currentCap === opt.value}
                onclick={() => chooseCap(dev, opt.value)}
              >
                {opt.label}
              </button>
            {/each}
          </div>
        </div>

        {#if confirmFullDeviceId === dev.id}
          <div class="warn-drawer" transition:expand={{ gap: 10 }}>
            <div class="warn-text">
              <Icon name="alert" size={13} />
              <span>{dict.capFullWarn}</span>
            </div>
            <div class="warn-btns">
              <button
                type="button"
                class="btn ghost sm"
                onclick={() => {
                  confirmFullDeviceId = null;
                }}
              >
                {dict.cancel}
              </button>
              <button
                type="button"
                class="btn danger-solid sm"
                onclick={() => {
                  confirmFullDeviceId = null;
                  onUpdateDevice(dev, dev.role, 'full' as NormMode);
                }}
              >
                {dict.confirm}
              </button>
            </div>
          </div>
        {/if}

        {#if bindings.length > 0}
          <div class="bindings-section">
            <div class="bindings-head">{dict.deviceTextBindings}</div>
            {#each bindings as b (b.id)}
              <div class="binding-row">
                <span class="binding-label truncate">
                  {b.protocol.toUpperCase()} · {b.label}
                </span>
                <button
                  type="button"
                  class="revoke-link"
                  disabled={busyAction === `rb-${b.id}`}
                  onclick={() => onRevokeBinding(b.id)}
                >
                  {dict.revoke}
                </button>
              </div>
            {/each}
          </div>
        {/if}

        <!-- Footer: two-step remove -->
        <div class="dev-foot">
          {#if confirmRemoveId === dev.id}
            <button
              type="button"
              class="btn ghost sm"
              onclick={() => {
                confirmRemoveId = null;
              }}
            >
              {dict.cancel}
            </button>
            <button
              type="button"
              class="btn danger-solid sm"
              onclick={() => {
                confirmRemoveId = null;
                onRevokeDevice(dev.id);
              }}
            >
              <Icon name="trash" size={12} />
              {dict.deviceRemoveConfirm}
            </button>
          {:else}
            <button
              type="button"
              class="btn danger sm"
              class:busy={removing}
              onclick={() => {
                confirmRemoveId = dev.id;
              }}
            >
              <span class="btn-label"><Icon name="trash" size={12} /> {dict.deviceRemove}</span>
              {#if removing}<span class="btn-spinner" aria-hidden="true"></span>{/if}
            </button>
          {/if}
        </div>
      </article>
    {/each}
  {/if}
</div>

<style>
  .empty-card {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    box-shadow: var(--card-shadow);
    padding: 32px 20px;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 8px;
    text-align: center;
  }

  .empty-icon {
    width: 48px;
    height: 48px;
    border-radius: var(--radius-card);
    background: var(--surface);
    color: var(--text-2);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    margin-bottom: 4px;
  }

  .empty-title {
    font-size: var(--fs-title);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
  }

  .empty-hint {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    line-height: 1.5;
    max-width: 280px;
    margin-bottom: 8px;
  }

  .device-card {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    box-shadow: var(--card-shadow);
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .dev-head {
    display: flex;
    align-items: center;
    gap: 12px;
  }

  .dev-icon-wrap {
    width: 36px;
    height: 36px;
    border-radius: var(--radius-md);
    background: var(--surface);
    color: var(--text-2);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
    transition:
      background-color var(--dur-std) var(--ease-std),
      color var(--dur-std) var(--ease-std);
  }
  .dev-icon-wrap.online {
    color: var(--text-1);
  }

  .dev-meta {
    flex: 1;
    min-width: 0;
  }

  .dev-name-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .dev-name {
    font-size: var(--fs-title);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
  }

  .dev-id {
    font-size: var(--fs-caption);
    margin-top: 1px;
  }

  .status-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: var(--fs-caption);
    font-weight: var(--fw-medium);
    line-height: 20px;
    padding: 0 8px;
    white-space: nowrap;
    border-radius: var(--radius-full);
    background: var(--surface);
    color: var(--text-3);
    flex-shrink: 0;
    transition:
      background-color var(--dur-std) var(--ease-std),
      color var(--dur-std) var(--ease-std);
  }
  .status-pill .dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--dot-idle);
    transition: background-color var(--dur-std) var(--ease-std);
  }
  .status-pill.online {
    background: var(--ok-soft);
    color: var(--ok);
  }
  .status-pill.online .dot {
    background: var(--ok);
  }

  .control-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding-top: 12px;
    border-top: 0.5px solid var(--divider);
  }

  .ctrl-label {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    flex-shrink: 0;
  }

  .ctrl-seg {
    width: 176px;
  }

  .cap-block {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  /* Same language as the segmented control: white knob on a grey track, wrapping if needed. */
  .cap-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 2px;
    padding: 2px;
    border-radius: var(--radius-sm);
    background: var(--seg-track);
  }

  .cap-pill {
    flex: 1 1 auto;
    height: 26px;
    padding: 0 6px;
    border-radius: calc(var(--radius-sm) - 2px);
    background: transparent;
    font-size: var(--fs-footnote);
    font-weight: var(--fw-medium);
    color: var(--text-2);
    white-space: nowrap;
    transition:
      background-color var(--dur-quick) var(--ease-out),
      box-shadow var(--dur-quick) var(--ease-out),
      color var(--dur-quick) var(--ease-out),
      transform var(--dur-quick) var(--ease-spring);
  }
  .cap-pill:hover {
    color: var(--text-1);
  }
  .cap-pill.active,
  .cap-pill.active:hover {
    background: var(--seg-thumb);
    box-shadow: var(--seg-shadow);
    color: var(--text-1);
  }
  .cap-pill.warn,
  .cap-pill.warn:hover {
    color: var(--err);
  }

  .warn-drawer {
    background: var(--surface);
    border-radius: var(--radius-md);
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .warn-text {
    display: flex;
    align-items: flex-start;
    gap: 8px;
    font-size: var(--fs-footnote);
    color: var(--text-1);
    line-height: 1.5;
  }
  .warn-text :global(svg) {
    flex-shrink: 0;
    margin-top: 2px;
    color: var(--err);
  }

  .warn-btns {
    display: flex;
    justify-content: flex-end;
    gap: 8px;
  }
  .warn-btns :global(.btn.ghost) {
    background: var(--card-solid);
    box-shadow: 0 0 0 0.5px var(--border);
  }

  .bindings-section {
    background: var(--surface);
    border-radius: var(--radius-sm);
    padding: 8px 10px;
    display: flex;
    flex-direction: column;
    gap: 4px;
  }

  .bindings-head {
    font-size: var(--fs-caption);
    font-weight: var(--fw-medium);
    color: var(--text-3);
    padding-top: 2px;
  }

  .binding-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: var(--fs-footnote);
  }

  .binding-label {
    color: var(--text-2);
  }

  .revoke-link {
    min-height: 24px;
    padding: 0 6px;
    margin-right: -6px;
    border-radius: 6px;
    font-size: var(--fs-footnote);
    color: var(--err);
    flex-shrink: 0;
  }
  .revoke-link:hover:not(:disabled) {
    background: var(--err-soft);
  }

  .dev-foot {
    display: flex;
    justify-content: flex-end;
    gap: 8px;
    padding-top: 12px;
    border-top: 0.5px solid var(--divider);
  }

  .btn-label {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
</style>
