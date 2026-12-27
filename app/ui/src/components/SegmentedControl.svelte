<script lang="ts">
  import { pop } from '../lib/motion';
  import { glassLens } from '../lib/liquid-glass/lens';
  import AnimatedNumber from './AnimatedNumber.svelte';
  export interface SegOption {
    value: string;
    label: string;
    badge?: number;
  }

  let {
    options,
    value,
    compact = false,
    ariaLabel = undefined,
    keyboardSelects = true,
    onchange,
  }: {
    options: SegOption[];
    value: string;
    compact?: boolean;
    ariaLabel?: string;
    /**
     * `true` (tabs): arrow keys / Home / End select immediately. `false` (settings such as the
     * permission cap): those keys only move focus; Enter or Space on the focused segment selects,
     * so a stray key press can never change a security setting.
     */
    keyboardSelects?: boolean;
    onchange: (val: string) => void;
  } = $props();

  let rootEl = $state<HTMLElement | null>(null);

  let activeIndex = $derived(
    Math.max(
      0,
      options.findIndex((o) => o.value === value),
    ),
  );

  /**
   * The thumb glides on a spring and briefly stretches along its travel (a Liquid Glass droplet
   * feel). Restarted on every index change; skipped on first render and under reduced motion.
   */
  let moving = $state(false);
  let prevIndex = -1;
  let moveTimer: ReturnType<typeof setTimeout> | null = null;
  $effect(() => {
    const idx = activeIndex;
    if (prevIndex !== -1 && idx !== prevIndex) {
      moving = false;
      requestAnimationFrame(() => {
        moving = true;
        if (moveTimer) clearTimeout(moveTimer);
        moveTimer = setTimeout(() => (moving = false), 340);
      });
    }
    prevIndex = idx;
  });

  /**
   * Arrow keys / Home / End move focus (WAI-ARIA tabs). With `keyboardSelects` they also select;
   * otherwise only Enter / Space (the native button activation) changes the value.
   */
  function handleKeydown(e: KeyboardEvent) {
    const buttons = rootEl ? Array.from(rootEl.querySelectorAll<HTMLButtonElement>('.seg-btn')) : [];
    const focused = buttons.findIndex((b) => b === document.activeElement);
    const from = keyboardSelects || focused < 0 ? activeIndex : focused;
    let next = -1;
    if (e.key === 'ArrowRight' || e.key === 'ArrowDown') next = (from + 1) % options.length;
    else if (e.key === 'ArrowLeft' || e.key === 'ArrowUp')
      next = (from - 1 + options.length) % options.length;
    else if (e.key === 'Home') next = 0;
    else if (e.key === 'End') next = options.length - 1;
    if (next < 0) return;
    e.preventDefault();
    if (keyboardSelects) onchange(options[next].value);
    buttons[next]?.focus();
  }
</script>

<div
  class="seg"
  class:compact
  role="tablist"
  tabindex="-1"
  aria-label={ariaLabel}
  bind:this={rootEl}
  use:glassLens={options[activeIndex]?.value ?? ''}
  onkeydown={handleKeydown}
  style={`--count: ${options.length}; --idx: ${activeIndex};`}
>
  <span class="seg-thumb" class:moving data-glass-highlight aria-hidden="true"></span>
  {#each options as opt, i (opt.value)}
    <button
      type="button"
      role="tab"
      aria-selected={opt.value === value}
      tabindex={i === activeIndex ? 0 : -1}
      class="seg-btn"
      class:active={opt.value === value}
      onclick={() => onchange(opt.value)}
    >
      <span class="seg-label">{opt.label}</span>
      {#if opt.badge && opt.badge > 0}
        <span class="seg-badge tnum" transition:pop><AnimatedNumber value={opt.badge} /></span>
      {/if}
    </button>
  {/each}
</div>

<style>
  .seg {
    position: relative;
    display: grid;
    grid-template-columns: repeat(var(--count), minmax(0, 1fr));
    padding: 3px;
    border-radius: var(--radius-full);
    background: var(--seg-track);
    width: 100%;
  }
  .seg:focus {
    outline: none;
  }

  .seg.compact {
    padding: 2px;
    border-radius: var(--radius-sm);
  }

  .seg-thumb {
    position: absolute;
    top: 3px;
    bottom: 3px;
    left: 3px;
    width: calc((100% - 6px) / var(--count));
    border-radius: var(--radius-full);
    background: var(--seg-thumb);
    box-shadow: var(--seg-shadow);
    translate: calc(var(--idx) * 100%) 0;
    transition: translate 320ms var(--ease-spring);
    pointer-events: none;
  }
  /* The WebGL lens (lib/liquid-glass) is drawn instead of the thumb while it travels or is held; a label it passes reads
     as an unchosen one, because the lens paints it in the chosen colour itself. */
  .seg:global([data-glass-moving]) .seg-thumb {
    visibility: hidden;
  }
  .seg:global([data-glass-moving]) .seg-btn {
    transition: none;
  }
  .seg:global([data-glass-traveling]) .seg-btn.active {
    color: var(--text-2);
  }
  .seg-thumb.moving {
    animation: thumbStretch 320ms var(--ease-out);
  }
  @keyframes thumbStretch {
    35% {
      scale: 1.04 0.96;
    }
    to {
      scale: 1 1;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .seg-thumb {
      transition-duration: 120ms;
    }
    .seg-thumb.moving {
      animation: none;
    }
  }

  .seg.compact .seg-thumb {
    top: 2px;
    bottom: 2px;
    left: 2px;
    width: calc((100% - 4px) / var(--count));
    border-radius: calc(var(--radius-sm) - 2px);
  }

  .seg-btn {
    position: relative;
    z-index: 1;
    min-width: 0;
    height: 28px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 5px;
    padding: 0 6px;
    border-radius: var(--radius-full);
    font-size: var(--fs-body);
    font-weight: var(--fw-medium);
    color: var(--text-2);
    white-space: nowrap;
  }
  .seg-btn:hover:not(.active) {
    color: var(--text-1);
  }
  .seg-btn:focus-visible {
    outline-offset: -1px;
  }

  .seg.compact .seg-btn {
    height: 26px;
    font-size: var(--fs-footnote);
    padding: 0 4px;
    border-radius: calc(var(--radius-sm) - 2px);
  }

  .seg-btn {
    transition: color var(--dur-quick) var(--ease-out);
  }
  /* Weight stays constant so labels never shift width when selected. */
  .seg-btn.active {
    color: var(--text-1);
  }
  .seg-btn:active:not(.active) .seg-label {
    opacity: 0.7;
  }

  .seg-label {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  /* Neutral count badge: no accent in the navigation. */
  .seg-badge {
    min-width: 17px;
    height: 17px;
    padding: 0 5px;
    border-radius: var(--radius-full);
    background: var(--select-soft);
    color: var(--text-2);
    font-size: var(--fs-micro);
    font-weight: 600;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
</style>
