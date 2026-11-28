<script lang="ts">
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
    onchange,
  }: {
    options: SegOption[];
    value: string;
    compact?: boolean;
    ariaLabel?: string;
    onchange: (val: string) => void;
  } = $props();

  let rootEl = $state<HTMLElement | null>(null);

  let activeIndex = $derived(
    Math.max(
      0,
      options.findIndex((o) => o.value === value),
    ),
  );

  /** Arrow keys / Home / End move the selection, roving focus with it (WAI-ARIA tabs). */
  function handleKeydown(e: KeyboardEvent) {
    let next = -1;
    if (e.key === 'ArrowRight' || e.key === 'ArrowDown') next = (activeIndex + 1) % options.length;
    else if (e.key === 'ArrowLeft' || e.key === 'ArrowUp')
      next = (activeIndex - 1 + options.length) % options.length;
    else if (e.key === 'Home') next = 0;
    else if (e.key === 'End') next = options.length - 1;
    if (next < 0) return;
    e.preventDefault();
    onchange(options[next].value);
    const btn = rootEl?.querySelectorAll<HTMLButtonElement>('.seg-btn')[next];
    btn?.focus();
  }
</script>

<div
  class="seg"
  class:compact
  role="tablist"
  tabindex="-1"
  aria-label={ariaLabel}
  bind:this={rootEl}
  onkeydown={handleKeydown}
  style={`--count: ${options.length}; --idx: ${activeIndex};`}
>
  <span class="seg-thumb" aria-hidden="true"></span>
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
        <span class="seg-badge tnum">{opt.badge}</span>
      {/if}
    </button>
  {/each}
</div>

<style>
  .seg {
    position: relative;
    display: grid;
    grid-template-columns: repeat(var(--count), minmax(0, 1fr));
    padding: 2.5px;
    border-radius: var(--radius-md);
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
    top: 2.5px;
    bottom: 2.5px;
    left: 2.5px;
    width: calc((100% - 5px) / var(--count));
    border-radius: var(--radius-sm);
    background: var(--seg-thumb);
    box-shadow: var(--seg-shadow);
    transform: translateX(calc(var(--idx) * 100%));
    transition: transform 200ms var(--ease-out);
    pointer-events: none;
  }

  .seg.compact .seg-thumb {
    top: 2px;
    bottom: 2px;
    left: 2px;
    width: calc((100% - 4px) / var(--count));
    border-radius: 5.5px;
  }

  .seg-btn {
    position: relative;
    z-index: 1;
    min-width: 0;
    height: 26px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 4px;
    padding: 0 6px;
    border-radius: var(--radius-sm);
    font-size: var(--fs-body);
    font-weight: 500;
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
    height: 24px;
    font-size: var(--fs-caption);
    padding: 0 4px;
    border-radius: 5.5px;
  }

  .seg-btn.active {
    color: var(--text-1);
    font-weight: 600;
  }

  .seg-label {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  /* Neutral count badge: no accent in the navigation. */
  .seg-badge {
    min-width: 16px;
    height: 16px;
    padding: 0 4px;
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
