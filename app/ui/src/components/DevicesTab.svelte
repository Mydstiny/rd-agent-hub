<script lang="ts">
  import type { Dict } from '../lib/i18n';
  import type { ApprovedBindingDto, DeviceRole, HubSnapshotDto, NormMode, PairedDeviceDto } from '../lib/types';
  import Icon from './Icons.svelte';
  import SegmentedControl from './SegmentedControl.svelte';

  let {
    dict,
    snapshot,
    nowMs,
    onUpdateDevice,
    onRevokeDevice,
    onRevokeBinding,
    onGoPair,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    nowMs: number;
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
      <article class="device-card">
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

        <!-- Role Segmented Control -->
        <div class="control-row">
          <span class="ctrl-label">{dict.roleLabel}</span>
          <div class="ctrl-seg">
            <SegmentedControl
              options={roleOptions}
              value={dev.role}
              compact={true}
              onchange={(val) => onUpdateDevice(dev, val as DeviceRole, currentCap)}
            />
          </div>
        </div>

        <!-- Permission Cap Pill Strip -->
        <div class="cap-block">
          <span class="ctrl-label">{dict.capLabel}</span>
          <div class="cap-pills">
            {#each capOptions as opt (opt.value)}
              <button
                type="button"
                class="cap-pill"
                class:active={currentCap === opt.value}
                class:warn={opt.value === 'full' && currentCap === 'full'}
                onclick={() => chooseCap(dev, opt.value)}
              >
                {opt.label}
              </button>
            {/each}
          </div>
        </div>

        {#if confirmFullDeviceId === dev.id}
          <div class="warn-drawer">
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

        <!-- TextHelper Bindings -->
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
                  onclick={() => onRevokeBinding(b.id)}
                >
                  {dict.revoke}
                </button>
              </div>
            {/each}
          </div>
        {/if}

        <!-- Footer: Safe two-step Revoke -->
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
              onclick={() => {
                confirmRemoveId = dev.id;
              }}
            >
              <Icon name="trash" size={12} />
              {dict.deviceRemove}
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
    padding: 28px 18px;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 8px;
    text-align: center;
  }

  .empty-icon {
    width: 44px;
    height: 44px;
    border-radius: 12px;
    background: var(--surface);
    color: var(--text-3);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    margin-bottom: 2px;
  }

  .empty-title {
    font-size: 13px;
    font-weight: 600;
    color: var(--text-1);
  }

  .empty-hint {
    font-size: 11.5px;
    color: var(--text-3);
    margin-bottom: 4px;
  }

  .device-card {
    background: var(--card);
    border: 0.5px solid var(--border);
    border-radius: var(--radius-card);
    padding: 12px;
    display: flex;
    flex-direction: column;
    gap: 10px;
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.025);
  }

  .dev-head {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .dev-icon-wrap {
    width: 34px;
    height: 34px;
    border-radius: 9px;
    background: var(--surface);
    color: var(--text-2);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .dev-icon-wrap.online {
    background: var(--ok-soft);
    color: var(--ok);
  }

  .dev-meta {
    flex: 1;
    min-width: 0;
  }

  .dev-name-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
  }

  .dev-name {
    font-size: 13px;
    font-weight: 600;
    color: var(--text-1);
  }

  .dev-id {
    font-size: 10.5px;
    margin-top: 1px;
  }

  .status-pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 10.5px;
    font-weight: 500;
    padding: 2px 7px;
    border-radius: 99px;
    background: var(--surface);
    color: var(--text-3);
    flex-shrink: 0;
  }
  .status-pill .dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--text-3);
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
    gap: 10px;
    padding-top: 8px;
    border-top: 0.5px solid var(--divider);
  }

  .ctrl-label {
    font-size: 11.5px;
    color: var(--text-2);
    font-weight: 500;
    flex-shrink: 0;
  }

  .ctrl-seg {
    width: 158px;
  }

  .cap-block {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }

  .cap-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 5px;
  }

  .cap-pill {
    height: 24px;
    padding: 0 8px;
    border-radius: 7px;
    background: var(--surface);
    border: 0.5px solid transparent;
    font-size: 11px;
    font-weight: 500;
    color: var(--text-2);
  }
  .cap-pill:hover {
    background: var(--surface-hover);
    color: var(--text-1);
  }
  .cap-pill.active {
    background: var(--accent-soft);
    border-color: var(--accent-border);
    color: var(--accent);
    font-weight: 600;
  }
  .cap-pill.warn {
    background: var(--warn-soft);
    border-color: color-mix(in srgb, var(--warn) 38%, transparent);
    color: var(--warn);
  }

  .warn-drawer {
    background: var(--warn-soft);
    border: 0.5px solid color-mix(in srgb, var(--warn) 35%, transparent);
    border-radius: var(--radius-md);
    padding: 9px 10px;
    display: flex;
    flex-direction: column;
    gap: 8px;
    animation: cardReveal 160ms var(--ease-spring);
  }

  .warn-text {
    display: flex;
    align-items: flex-start;
    gap: 6px;
    font-size: 11.5px;
    color: var(--warn);
    line-height: 1.4;
  }

  .warn-btns {
    display: flex;
    justify-content: flex-end;
    gap: 6px;
  }

  .bindings-section {
    background: var(--surface);
    border-radius: var(--radius-sm);
    padding: 8px 9px;
    display: flex;
    flex-direction: column;
    gap: 5px;
  }

  .bindings-head {
    font-size: 10.5px;
    font-weight: 600;
    color: var(--text-3);
  }

  .binding-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: 11.5px;
  }

  .binding-label {
    color: var(--text-2);
  }

  .revoke-link {
    font-size: 11px;
    color: var(--err);
    font-weight: 500;
    flex-shrink: 0;
  }

  .dev-foot {
    display: flex;
    justify-content: flex-end;
    gap: 6px;
    padding-top: 4px;
    border-top: 0.5px solid var(--divider);
  }
</style>
