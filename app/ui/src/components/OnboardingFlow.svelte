<script lang="ts">
  import type { TransitionConfig } from 'svelte/transition';
  import hubLogo from '../assets/hub-logo.png';
  import { fmt, type Dict } from '../lib/i18n';
  import { DUR, EASE, expand, fadeQuick, qrReveal, reducedMotion, rise } from '../lib/motion';
  import type { EngineRowDto, FirewallStatusDto, HubSnapshotDto, QrPairDto } from '../lib/types';
  import EngineBadge from './EngineBadge.svelte';
  import Icon from './Icons.svelte';
  import Toggle from './Toggle.svelte';

  let {
    dict,
    snapshot,
    qrPair = null,
    copiedLink,
    busyAction,
    firewallStatus = null,
    onPickFolder,
    onAddRoot,
    onRemoveRoot,
    onRefreshQr,
    onCopyLink,
    onToggleAutostart,
    onCheckFirewall,
    onToggleTextHelper,
    onOpenAxSettings,
    onComplete,
  }: {
    dict: Dict;
    snapshot: HubSnapshotDto;
    qrPair?: QrPairDto | null;
    copiedLink: boolean;
    busyAction: string | null;
    firewallStatus?: FirewallStatusDto | null;
    onPickFolder: () => void;
    onAddRoot: (path: string) => void;
    onRemoveRoot: (path: string) => void;
    onRefreshQr: () => void;
    onCopyLink: () => void;
    onToggleAutostart?: (enabled: boolean) => void;
    onCheckFirewall?: () => void;
    onToggleTextHelper?: (enabled: boolean) => void;
    onOpenAxSettings?: (skydive?: boolean) => void;
    onComplete: () => void;
  } = $props();

  const STEPS = [1, 2, 3, 4, 5, 6] as const;
  type Step = (typeof STEPS)[number];
  const LAST: Step = 6;
  const QUARANTINE_CMD = 'xattr -dr com.apple.quarantine "/Applications/RD Agent Hub.app"';

  const platform =
    typeof document !== 'undefined' ? (document.documentElement.dataset.platform ?? '') : '';
  const isMac = platform === 'mac';
  const isWindows = platform === 'windows';

  let step = $state<Step>(1);
  /** 1 = forward, -1 = back; drives which side the step content enters from. */
  let stepDir = $state<1 | -1>(1);
  let cmdCopied = $state(false);
  let firewallAsked = false;

  /** New step enters 28px from the direction of travel on a soft spring; old leaves 12px. */
  function stepIn(_node: Element): TransitionConfig {
    if (reducedMotion()) return { duration: DUR.reduced, css: (t) => `opacity: ${t}` };
    const dx = 28 * stepDir;
    return {
      duration: 420,
      delay: 70,
      easing: (t) => t,
      css: (t) => {
        const e = EASE.out(t);
        const s = 1 - Math.exp(-8 * t) * Math.cos(7 * t);
        return `opacity: ${Math.min(1, e * 1.6)}; transform: translateX(${(1 - s) * dx}px)`;
      },
    };
  }
  function stepOut(_node: Element): TransitionConfig {
    if (reducedMotion()) return { duration: DUR.reduced, css: (t) => `opacity: ${t}` };
    const dx = -12 * stepDir;
    return {
      duration: DUR.quick,
      easing: EASE.in,
      css: (t, u) => `opacity: ${t}; transform: translateX(${u * dx}px) scale(${1 - u * 0.015})`,
    };
  }

  function enter(next: Step) {
    step = next;
    if (next === 4 && !firewallAsked && onCheckFirewall) {
      firewallAsked = true;
      onCheckFirewall();
    }
    if (next === LAST && !qrPair) onRefreshQr();
  }

  function goNext() {
    stepDir = 1;
    if (step === 3 && snapshot.roots.length === 0) return;
    if (step === LAST) {
      onComplete();
      return;
    }
    enter((step + 1) as Step);
  }

  function goBack() {
    stepDir = -1;
    if (step > 1) enter((step - 1) as Step);
  }

  async function copyCmd() {
    try {
      await navigator.clipboard.writeText(QUARANTINE_CMD);
      cmdCopied = true;
      setTimeout(() => (cmdCopied = false), 1600);
    } catch {
      /* clipboard unavailable: the command stays selectable */
    }
  }

  function compactPath(p: string): string {
    return p
      .replace(/^\/Users\/[^/]+/, '~')
      .replace(/^\/home\/[^/]+/, '~')
      .replace(/^[A-Za-z]:\\Users\\[^\\]+/, '~');
  }

  let fwLabel = $derived(
    !firewallStatus
      ? null
      : firewallStatus.firewallState === 'open'
        ? dict.onbFwOpen
        : firewallStatus.firewallState === 'enabled'
          ? dict.onbFwEnabled
          : dict.onbFwUnknown,
  );
  let axGranted = $derived(snapshot.texthelper.permission === 'granted');

  function appsText(eng: EngineRowDto): string {
    const cli = eng.apps.includes('cli');
    const desktop = eng.apps.includes('desktop');
    if (cli && desktop) return dict.engineBothApps;
    if (desktop) return dict.engineSourceDesktop;
    return eng.installed ? dict.engineSourceCli : dict.engineMissing;
  }
</script>

<div class="onb-wrap">
  <div class="onb-head">
    <div class="step-dots" role="img" aria-label={fmt(dict.onbStep, { n: step })}>
      {#each STEPS as s (s)}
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
          <img class="hero-emblem" src={hubLogo} alt="" draggable="false" />
          <h1 class="onb-title">{dict.onb1Title}</h1>
          <p class="onb-desc">{dict.onb1Body}</p>
          <p class="onb-beta"><span class="beta-chip">Beta</span>{dict.onbBeta}</p>
          <div class="info-card" in:rise|global={{ delay: 160 }}>
            <div class="info-head">
              <span class="info-icon ok"><Icon name="check" size={13} /></span>
              <span class="info-title">{dict.onbGateTitle}</span>
            </div>
            <p class="info-desc">{isWindows ? dict.onbGateBodyWin : dict.onbGateBodyMac}</p>
            {#if isMac}
              <div class="cmd-label">{dict.onbGateCmd}</div>
              <div class="cmd-row">
                <code class="cmd mono">{QUARANTINE_CMD}</code>
                <button
                  type="button"
                  class="icon-btn cmd-copy"
                  title={dict.onbCopyCmd}
                  aria-label={cmdCopied ? dict.onbCmdCopied : dict.onbCopyCmd}
                  onclick={() => void copyCmd()}
                >
                  {#key cmdCopied}
                    <span class="cmd-icon" in:fadeQuick={{ duration: 140 }}>
                      <Icon name={cmdCopied ? 'check' : 'copy'} size={12} />
                    </span>
                  {/key}
                </button>
              </div>
            {/if}
          </div>
          <div class="trust-card" in:rise|global={{ delay: 230 }}>
            <Icon name="shield" size={16} />
            <span>{dict.lanNote}</span>
          </div>
        {:else if step === 2}
          <h2 class="onb-title">{dict.onb2Title}</h2>
          <p class="onb-desc">{dict.onb2Body}</p>
          <div class="group-card onb-list">
            {#each snapshot.engines as eng, idx (eng.id)}
              <div class="onb-row" class:divided={idx > 0} in:rise|global={{ delay: 120 + idx * 70 }}>
                <EngineBadge engineId={eng.id} size={28} dimmed={!eng.installed} />
                <div class="onb-row-text">
                  <div class="onb-row-name">{eng.displayName}</div>
                  <div class="onb-row-sub tnum">
                    {appsText(eng)}{eng.version ? ` · ${eng.version}` : ''}
                  </div>
                </div>
                <span class="onb-pill" class:ok={eng.installed && !eng.signedOut}>
                  {!eng.installed
                    ? eng.apps.length > 0
                      ? dict.engineDesktopOnly
                      : dict.engineMissing
                    : eng.signedOut
                      ? dict.engineSignedOut
                      : dict.engineReady}
                </span>
              </div>
            {/each}
          </div>
        {:else if step === 3}
          <h2 class="onb-title">{dict.onb3Title}</h2>
          <p class="onb-desc">{dict.onb3Body}</p>
          <div class="group-card onb-list">
            {#if snapshot.roots.length === 0}
              <div class="onb-empty" in:fadeQuick>
                <Icon name="folder" size={18} />
                <span>{dict.rootsEmpty}</span>
              </div>
            {:else}
              {#each snapshot.roots as root, idx (root)}
                <div class="onb-row" class:divided={idx > 0} transition:expand>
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
          {#if snapshot.suggestedRoots.filter((d) => !snapshot.roots.includes(d)).length > 0}
            <div class="suggested-wrap">
              <div class="suggested-label">{dict.onbSuggestedDirs}</div>
              <div class="suggested-chips">
                {#each snapshot.suggestedRoots.filter((d) => !snapshot.roots.includes(d)) as dir (dir)}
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
        {:else if step === 4}
          <h2 class="onb-title">{dict.onbPermTitle}</h2>
          <p class="onb-desc">{fmt(dict.onbPermBody, { port: snapshot.port })}</p>

          <div class="perm-card" in:rise|global={{ delay: 120 }}>
            <div class="perm-head">
              <span class="perm-icon"><Icon name="wifi" size={14} /></span>
              <div class="perm-text">
                <div class="perm-title">{dict.onbNetTitle}</div>
                <div class="perm-desc">{isWindows ? dict.onbNetDescWin : dict.onbNetDescMac}</div>
              </div>
            </div>
            <div class="perm-status-row">
              <span class="status-dot" class:ok={snapshot.listening} class:err={!snapshot.listening}></span>
              <span class="perm-status tnum">
                {fmt(snapshot.listening ? dict.onbNetListening : dict.onbNetNotListening, {
                  port: snapshot.port,
                })}
              </span>
              {#if onCheckFirewall}
                <button
                  type="button"
                  class="link-action"
                  disabled={busyAction === 'fw'}
                  onclick={onCheckFirewall}
                >
                  <Icon name="refresh" size={11} className={busyAction === 'fw' ? 'spin' : ''} />
                  {dict.firewallCheck}
                </button>
              {/if}
            </div>
            {#if fwLabel}
              <div
                class="fw-line"
                class:warn={firewallStatus?.firewallState === 'enabled'}
                transition:expand
              >
                {fwLabel}
              </div>
            {/if}
          </div>

          {#if isMac && onToggleTextHelper}
            <div class="perm-card" in:rise|global={{ delay: 190 }}>
              <div class="perm-head">
                <span class="perm-icon"><Icon name="accessibility" size={14} /></span>
                <div class="perm-text">
                  <div class="perm-title">{dict.onbAxTitle}</div>
                  <div class="perm-desc">{dict.onbAxDesc}</div>
                </div>
                <Toggle
                  checked={snapshot.texthelper.enabled}
                  ariaLabel={dict.onbAxTitle}
                  onchange={(next) => onToggleTextHelper(next)}
                />
              </div>
              {#if snapshot.texthelper.enabled}
                <div class="perm-status-row" transition:expand>
                  <span class="status-dot" class:ok={axGranted} class:warn={!axGranted}></span>
                  <span class="perm-status">{axGranted ? dict.permGranted : dict.permDenied}</span>
                  {#if !axGranted && onOpenAxSettings}
                    <button type="button" class="link-action" onclick={() => onOpenAxSettings()}>
                      {dict.permAxGuide}
                    </button>
                  {/if}
                </div>
              {/if}
            </div>
          {/if}
        {:else if step === 5}
          <div class="login-emblem" class:on={snapshot.autostartEnabled} aria-hidden="true">
            <Icon name="power" size={26} />
          </div>
          <h2 class="onb-title">{dict.onbLoginTitle}</h2>
          <p class="onb-desc">{dict.onbLoginBody}</p>
          {#if onToggleAutostart}
            <div class="onb-autostart-card" in:rise|global={{ delay: 140 }}>
              <div class="onb-autostart-text">
                <div class="onb-autostart-title">{dict.onbAutostartTitle}</div>
                {#key snapshot.autostartEnabled}
                  <div class="onb-autostart-desc" in:fadeQuick>
                    {snapshot.autostartEnabled ? dict.onbLoginOn : dict.onbLoginOff}
                  </div>
                {/key}
              </div>
              <Toggle
                checked={snapshot.autostartEnabled}
                disabled={busyAction === 'autostart'}
                ariaLabel={dict.onbAutostartTitle}
                onchange={(next) => onToggleAutostart(next)}
              />
            </div>
            <div class="login-where">{isWindows ? dict.onbLoginWhereWin : dict.onbLoginWhere}</div>
          {/if}
        {:else}
          <h2 class="onb-title">{dict.onb4Title}</h2>
          <p class="onb-desc">{dict.onb4Body}</p>
          <div class="onb-qr-wrap">
            {#if qrPair}
              <div class="onb-qr-frame" in:fadeQuick={{ duration: DUR.std }}>
                {#key qrPair.pairLink}
                  <div class="onb-qr-svg" in:qrReveal={{ delay: 60 }}>
                    {@html qrPair.svgQr}
                  </div>
                {/key}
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
        {/if}
      </div>
    {/key}
  </div>

  <div class="onb-foot">
    {#if step > 1}
      <button type="button" class="btn ghost lg" onclick={goBack} transition:fadeQuick>
        {dict.onbBack}
      </button>
    {/if}
    <button
      type="button"
      class="btn primary lg flex-1"
      disabled={step === 3 && snapshot.roots.length === 0}
      onclick={goNext}
    >
      {step === LAST ? dict.onbDone : dict.onbNext}
    </button>
  </div>
</div>

<style>
  .onb-wrap {
    flex: 1;
    min-height: 0;
    display: flex;
    flex-direction: column;
    padding: 8px 16px 16px;
    gap: 16px;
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
    min-height: 28px;
    font-size: var(--fs-footnote);
    color: var(--text-2);
    padding: 0 10px;
    margin-right: -6px;
    border-radius: var(--radius-full);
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
    padding: 8px 0;
    /* Soft fade where a long step scrolls under the header and above the footer. */
    -webkit-mask-image: linear-gradient(to bottom, transparent 0, #000 10px, #000 calc(100% - 14px), transparent 100%);
    mask-image: linear-gradient(to bottom, transparent 0, #000 10px, #000 calc(100% - 14px), transparent 100%);
  }
  .onb-body > :global(*) {
    flex-shrink: 0;
  }
  /* Centred when it fits, top-aligned and scrollable when it does not. */
  .onb-body > :global(:first-child) {
    margin-top: auto;
  }
  .onb-body > :global(:last-child) {
    margin-bottom: auto;
  }

  .hero-emblem {
    width: 72px;
    height: 72px;
    margin-bottom: 4px;
    filter: drop-shadow(0 6px 12px rgba(11, 26, 48, 0.2));
  }

  .onb-title {
    font-size: var(--fs-display);
    font-weight: var(--fw-semibold);
    letter-spacing: -0.015em;
    color: var(--text-1);
    text-align: center;
    line-height: 1.3;
    text-wrap: balance;
  }

  .onb-beta {
    font-size: var(--fs-caption, 11px);
    color: var(--text-3);
    text-align: center;
    line-height: 1.5;
    max-width: 320px;
    text-wrap: pretty;
  }

  .beta-chip {
    display: inline-block;
    margin-right: 6px;
    padding: 0 6px;
    border-radius: 6px;
    background: var(--accent);
    color: #fff;
    font-size: 10px;
    font-weight: 600;
    line-height: 16px;
  }

  .onb-desc {
    font-size: var(--fs-body);
    color: var(--text-2);
    text-align: center;
    line-height: 1.5;
    max-width: 320px;
    margin-bottom: 4px;
    text-wrap: pretty;
  }

  .trust-card {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 12px;
    border-radius: var(--radius-card);
    background: var(--surface);
    font-size: var(--fs-footnote);
    line-height: 1.45;
    color: var(--text-2);
    width: 100%;
  }

  .onb-list {
    width: 100%;
    flex-shrink: 0;
  }

  .onb-row {
    position: relative;
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 10px 12px;
  }
  .onb-row.divided::before {
    content: '';
    position: absolute;
    top: 0;
    left: 12px;
    right: 12px;
    height: 0.5px;
    background: var(--divider);
  }

  .onb-row-text {
    flex: 1;
    min-width: 0;
  }

  .onb-row-name {
    font-size: var(--fs-body);
    font-weight: var(--fw-semibold);
  }

  .onb-row-sub {
    font-size: var(--fs-footnote);
    color: var(--text-3);
  }

  .root-path {
    font-size: var(--fs-footnote);
  }

  .onb-pill {
    font-size: var(--fs-caption);
    line-height: 20px;
    padding: 0 8px;
    border-radius: var(--radius-full);
    background: transparent;
    color: var(--text-3);
    white-space: nowrap;
  }
  .onb-pill.ok {
    background: var(--surface);
    color: var(--text-1);
    font-weight: var(--fw-medium);
  }

  .onb-empty {
    padding: 20px 16px;
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 8px;
    text-align: center;
    font-size: var(--fs-footnote);
    color: var(--text-3);
  }

  .rm-btn {
    width: 28px;
    height: 28px;
    border-radius: var(--radius-full);
    color: var(--text-3);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .rm-btn:hover {
    background: var(--hover-overlay);
    color: var(--text-1);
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
    overflow: hidden;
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
    gap: 8px;
  }
  .suggested-label {
    font-size: var(--fs-footnote);
    color: var(--text-3);
  }
  .suggested-chips {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
  .suggested-chip {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    height: 28px;
    max-width: 100%;
    padding: 0 10px;
    border-radius: var(--radius-full);
    background: var(--card);
    border: 0.5px solid var(--border);
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .suggested-chip:hover {
    background: var(--surface-hover);
    color: var(--text-1);
  }
  .need-root-hint {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    text-align: center;
  }

  .onb-autostart-card {
    width: 100%;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    padding: 12px;
    border-radius: var(--radius-card);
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
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }
  .onb-autostart-desc {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    margin-top: 2px;
    line-height: 1.4;
  }


  .info-card,
  .perm-card {
    width: 100%;
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding: 12px;
    border-radius: var(--radius-card);
    background: var(--card);
    border: 0.5px solid var(--border);
    box-shadow: var(--card-shadow);
    text-align: left;
  }
  .info-head,
  .perm-head {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .info-icon {
    width: 20px;
    height: 20px;
    border-radius: var(--radius-full);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    background: var(--surface);
    color: var(--text-2);
    flex-shrink: 0;
  }
  .info-icon.ok {
    background: var(--ink);
    color: var(--on-ink);
  }
  .info-title,
  .perm-title {
    font-size: var(--fs-body);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
  }
  .info-desc,
  .perm-desc {
    font-size: var(--fs-footnote);
    color: var(--text-2);
    line-height: 1.45;
  }
  .cmd-label {
    font-size: var(--fs-caption);
    color: var(--text-3);
  }
  .cmd-row {
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .cmd {
    flex: 1;
    min-width: 0;
    padding: 6px 8px;
    border-radius: var(--radius-sm);
    background: var(--surface);
    font-size: var(--fs-caption);
    color: var(--text-1);
    white-space: nowrap;
    overflow-x: auto;
    user-select: text;
    -webkit-user-select: text;
    scrollbar-width: none;
    -webkit-mask-image: linear-gradient(to right, #000 calc(100% - 20px), transparent);
    mask-image: linear-gradient(to right, #000 calc(100% - 20px), transparent);
  }
  .cmd::-webkit-scrollbar {
    display: none;
  }
  .cmd-copy {
    width: 28px;
    height: 28px;
    flex-shrink: 0;
  }
  .cmd-icon {
    display: inline-flex;
  }

  .perm-icon {
    width: 28px;
    height: 28px;
    border-radius: var(--radius-sm);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    background: var(--surface);
    color: var(--text-1);
    flex-shrink: 0;
    align-self: flex-start;
  }
  .perm-text {
    flex: 1;
    min-width: 0;
  }
  .perm-status-row {
    display: flex;
    align-items: center;
    gap: 8px;
    padding-left: 38px;
  }
  .perm-status {
    flex: 1;
    min-width: 0;
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .status-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--dot-idle);
    flex-shrink: 0;
    transition: background-color var(--dur-std) var(--ease-std);
  }
  .status-dot.ok {
    background: var(--ok);
  }
  .status-dot.warn {
    background: var(--dot-idle);
  }
  .status-dot.err {
    background: var(--err);
  }
  .fw-line {
    padding-left: 38px;
    font-size: var(--fs-footnote);
    color: var(--text-3);
    line-height: 1.45;
  }
  .fw-line.warn {
    color: var(--text-1);
  }

  .login-emblem {
    width: 60px;
    height: 60px;
    border-radius: 18px;
    display: flex;
    align-items: center;
    justify-content: center;
    background: var(--card);
    border: 0.5px solid var(--border);
    box-shadow: var(--card-shadow);
    color: var(--text-3);
    transition:
      color var(--dur-slow) var(--ease-std),
      transform var(--dur-slow) var(--ease-spring);
  }
  .login-emblem.on {
    color: var(--text-1);
    transform: scale(1.04);
  }
  .login-where {
    font-size: var(--fs-footnote);
    color: var(--text-3);
    text-align: center;
  }

  .onb-qr-svg {
    width: 100%;
    height: 100%;
  }
  .onb-qr-svg :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
  }

  .flex-1 {
    flex: 1;
  }
</style>
