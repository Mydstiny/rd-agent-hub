<script lang="ts">
  import { onMount } from 'svelte';
  import type { Dict } from '../lib/i18n';
  import { expand, fadeQuick, reducedMotion, rise } from '../lib/motion';
  import Icon from './Icons.svelte';

  let {
    dict,
    onOpenSettings,
    onReRegister,
    onCheck,
    onClose,
  }: {
    dict: Dict;
    onOpenSettings: () => void;
    onReRegister: () => void;
    /** Whether macOS lets the Hub in right now. */
    onCheck: () => Promise<boolean>;
    onClose: () => void;
  } = $props();

  let granted = $state(false);
  let opened = $state(false);
  let stuck = $state(false);

  /** 0 pointer away · 1 over the row · 2 pressed · 3 switched on · 4 confirmed. */
  let beat = $state(0);
  const BEATS = [900, 700, 260, 1300, 2000];

  onMount(() => {
    let alive = true;
    let beatTimer: ReturnType<typeof setTimeout> | undefined;
    let checkTimer: ReturnType<typeof setTimeout> | undefined;
    let closeTimer: ReturnType<typeof setTimeout> | undefined;

    function step() {
      beatTimer = setTimeout(() => {
        beat = (beat + 1) % BEATS.length;
        step();
      }, BEATS[beat]);
    }
    if (reducedMotion()) beat = BEATS.length - 1;
    else step();

    async function check() {
      try {
        granted = await onCheck();
      } catch {
        /* asked again in a moment */
      }
      if (!alive) return;
      if (granted) {
        clearTimeout(beatTimer);
        beat = BEATS.length - 1;
        // Long enough to read that it worked.
        closeTimer = setTimeout(onClose, 2200);
        return;
      }
      checkTimer = setTimeout(() => void check(), 900);
    }
    void check();

    return () => {
      alive = false;
      clearTimeout(beatTimer);
      clearTimeout(checkTimer);
      clearTimeout(closeTimer);
    };
  });

  function open() {
    opened = true;
    onOpenSettings();
  }
</script>

<div class="guide" role="dialog" aria-label={dict.axGuideTitle}>
  <div class="head">
    <div class="title">{dict.axGuideTitle}</div>
    <button type="button" class="icon-btn" aria-label={dict.axGuideLater} title={dict.axGuideLater} onclick={onClose}>
      <Icon name="x" size={13} />
    </button>
  </div>

  <div class="film beat-{beat}" aria-hidden="true" in:rise|global={{ delay: 60 }}>
    <div class="window">
      <div class="bar">
        <i class="r"></i><i class="y"></i><i class="g"></i>
        <span>{dict.axGuidePane}</span>
      </div>
      <div class="row target">
        <span class="mark mono">&gt;_</span>
        <span class="name">RD Agent Hub</span>
        <span class="sw"><b></b></span>
      </div>
      <div class="row ghost">
        <span class="blank-mark"></span>
        <span class="blank-name"></span>
        <span class="sw"></span>
      </div>
    </div>
    <div class="confirm">{dict.axGuideConfirm}</div>
    <svg class="pointer" viewBox="0 0 14 20" width="17" height="24">
      <path
        d="M1 1 L1 16 L4.6 12.7 L7.2 18.6 L9.7 17.5 L7.1 11.8 L12 11.8 Z"
        fill="#111113"
        stroke="#fff"
        stroke-width="1.3"
        stroke-linejoin="round"
      />
    </svg>
  </div>

  {#if granted}
    <div class="done" role="status" in:fadeQuick>
      <span class="done-mark"><Icon name="check" size={16} /></span>
      <div>
        <div class="done-title">{dict.permGranted}</div>
        <div class="sub">{dict.axGuideDone}</div>
      </div>
    </div>
  {:else}
    <ol class="steps">
      <li class:now={!opened}>{dict.axGuideStep1}</li>
      <li class:now={opened}>{dict.axGuideStep2}</li>
      <li>{dict.axGuideStep3}</li>
    </ol>
    <button type="button" class="btn primary lg full" onclick={open}>
      {opened ? dict.axGuideOpenAgain : dict.openAxSettings}
    </button>
    <div class="waiting" role="status">
      <span class="status-dot warn"></span>
      {dict.axGuideWaiting}
    </div>
    <button type="button" class="stuck" aria-expanded={stuck} onclick={() => (stuck = !stuck)}>
      {dict.axGuideStuck}
    </button>
    {#if stuck}
      <div class="stuck-body" transition:expand>
        <p>{dict.axGuideStuckBody}</p>
        <button
          type="button"
          class="btn ghost full"
          onclick={() => {
            opened = true;
            onReRegister();
          }}
        >
          {dict.axGuideReset}
        </button>
      </div>
    {/if}
  {/if}
</div>

<style>
  .guide {
    flex: 1;
    min-height: 0;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 14px;
    padding: 12px 16px 16px;
  }
  .guide > :global(*) {
    flex-shrink: 0;
  }
  .head {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .title {
    font-size: var(--fs-display);
    font-weight: var(--fw-semibold);
    color: var(--text-1);
  }
  .sub {
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }

  .film {
    position: relative;
    height: 176px;
    border-radius: var(--radius-card);
    background: var(--surface);
    overflow: hidden;
  }
  .window {
    position: absolute;
    inset: 18px 30px auto;
    padding: 9px 10px 11px;
    border-radius: var(--radius-md);
    background: var(--card-solid);
    box-shadow: var(--shadow-float);
    display: grid;
    gap: 8px;
  }
  .bar {
    display: flex;
    align-items: center;
    gap: 5px;
    height: 16px;
    font-size: var(--fs-caption);
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }
  .bar i {
    width: 8px;
    height: 8px;
    border-radius: 50%;
  }
  .bar .r {
    background: #ff5f57;
  }
  .bar .y {
    background: #febc2e;
  }
  .bar .g {
    background: #28c840;
  }
  .bar span {
    margin-left: 6px;
  }
  .row {
    display: flex;
    align-items: center;
    gap: 9px;
    height: 40px;
    padding: 0 10px;
    border-radius: var(--radius-sm);
    background: var(--surface);
    box-shadow: inset 0 0 0 1.5px transparent;
    transition: box-shadow var(--dur-std) var(--ease-std);
  }
  .film:not(.beat-0) .target {
    box-shadow: inset 0 0 0 1.5px var(--accent);
  }
  .mark,
  .blank-mark {
    width: 24px;
    height: 24px;
    border-radius: 7px;
    display: grid;
    place-items: center;
    font-size: 10px;
    font-weight: 700;
    background: var(--ink);
    color: var(--on-ink);
  }
  .blank-mark,
  .blank-name {
    background: var(--surface-hover);
  }
  .blank-name {
    width: 92px;
    height: 8px;
    border-radius: 4px;
    margin-right: auto;
  }
  .ghost {
    opacity: 0.6;
  }
  .name {
    margin-right: auto;
    font-size: var(--fs-body);
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }
  .sw {
    position: relative;
    width: 36px;
    height: 21px;
    border-radius: 11px;
    background: var(--border-strong);
    transition: background-color var(--dur-std) var(--ease-std);
  }
  .sw b {
    position: absolute;
    top: 2px;
    left: 2px;
    width: 17px;
    height: 17px;
    border-radius: 50%;
    background: #fff;
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.25);
    transition: transform var(--dur-pane) var(--ease-spring);
  }
  .beat-2 .target .sw,
  .beat-3 .target .sw,
  .beat-4 .target .sw {
    background: var(--accent);
  }
  .beat-2 .target .sw b,
  .beat-3 .target .sw b,
  .beat-4 .target .sw b {
    transform: translateX(15px);
  }
  .confirm {
    position: absolute;
    left: 50%;
    bottom: 10px;
    padding: 6px 13px;
    border-radius: var(--radius-full);
    background: var(--card-solid);
    box-shadow: var(--shadow-float);
    font-size: var(--fs-footnote);
    color: var(--text-1);
    white-space: nowrap;
    opacity: 0;
    transform: translate(-50%, 8px) scale(0.94);
    transition:
      opacity var(--dur-std) var(--ease-std),
      transform var(--dur-pane) var(--ease-spring);
  }
  .beat-3 .confirm,
  .beat-4 .confirm {
    opacity: 1;
    transform: translate(-50%, 0) scale(1);
  }
  .pointer {
    position: absolute;
    right: 44px;
    top: 66px;
    filter: drop-shadow(0 2px 3px rgba(0, 0, 0, 0.3));
    transform: translate(0, 0);
    transform-origin: 0 0;
    transition: transform var(--dur-grow) var(--ease-spring);
  }
  .beat-0 .pointer {
    transform: translate(-150px, 78px);
  }
  .beat-2 .pointer {
    transform: scale(0.86);
  }

  .steps {
    margin: 0;
    padding: 0;
    list-style: none;
    counter-reset: s;
    display: grid;
    gap: 9px;
  }
  .steps li {
    counter-increment: s;
    display: flex;
    gap: 10px;
    font-size: var(--fs-body);
    line-height: 20px;
    color: var(--text-2);
    transition: color var(--dur-std) var(--ease-std);
  }
  .steps li::before {
    content: counter(s);
    flex-shrink: 0;
    width: 20px;
    height: 20px;
    border-radius: 50%;
    display: grid;
    place-items: center;
    font-size: var(--fs-caption);
    font-weight: var(--fw-semibold);
    background: var(--surface);
    color: var(--text-2);
    transition:
      background-color var(--dur-std) var(--ease-std),
      color var(--dur-std) var(--ease-std);
  }
  .steps li.now {
    color: var(--text-1);
  }
  .steps li.now::before {
    background: var(--ink);
    color: var(--on-ink);
  }
  .waiting {
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 7px;
    font-size: var(--fs-footnote);
    color: var(--text-2);
  }
  .waiting .status-dot {
    animation: breathe var(--dur-pulse) var(--ease-std) infinite alternate;
  }
  @keyframes breathe {
    to {
      opacity: 0.35;
    }
  }
  .stuck {
    align-self: center;
    min-height: 28px;
    padding: 0 10px;
    border-radius: var(--radius-full);
    font-size: var(--fs-footnote);
    color: var(--text-2);
    text-decoration: underline;
    text-underline-offset: 3px;
  }
  .stuck:hover {
    color: var(--text-1);
  }
  .stuck-body p {
    margin: 0 0 10px;
    font-size: var(--fs-footnote);
    line-height: 18px;
    color: var(--text-2);
  }
  .done {
    display: flex;
    align-items: center;
    gap: 12px;
    padding: 14px;
    border-radius: var(--radius-card);
    background: var(--card);
  }
  .done-mark {
    width: 32px;
    height: 32px;
    border-radius: 50%;
    display: grid;
    place-items: center;
    background: var(--accent);
    color: var(--on-accent);
  }
  .done-title {
    font-size: var(--fs-callout);
    font-weight: var(--fw-medium);
    color: var(--text-1);
  }
  @media (prefers-reduced-motion: reduce) {
    .film *,
    .steps li,
    .steps li::before {
      transition: none;
    }
    .waiting .status-dot {
      animation: none;
    }
  }
</style>
