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
    onchange,
  }: {
    options: SegOption[];
    value: string;
    compact?: boolean;
    onchange: (val: string) => void;
  } = $props();

  let activeIndex = $derived(
    Math.max(
      0,
      options.findIndex((o) => o.value === value),
    ),
  );
</script>

<div
  class="seg"
  class:compact
  role="tablist"
  style={`--count: ${options.length}; --idx: ${activeIndex};`}
>
  <span class="seg-thumb" aria-hidden="true"></span>
  {#each options as opt (opt.value)}
    <button
      type="button"
      role="tab"
      aria-selected={opt.value === value}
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
    border-radius: 9px;
    background: var(--seg-track);
    width: 100%;
  }

  .seg.compact {
    padding: 2px;
    border-radius: 7.5px;
  }

  .seg-thumb {
    position: absolute;
    top: 2.5px;
    bottom: 2.5px;
    left: 2.5px;
    width: calc((100% - 5px) / var(--count));
    border-radius: 7px;
    background: var(--seg-thumb);
    box-shadow: var(--seg-shadow);
    transform: translateX(calc(var(--idx) * 100%));
    transition: transform 240ms var(--ease-spring);
    pointer-events: none;
  }

  .seg.compact .seg-thumb {
    top: 2px;
    bottom: 2px;
    left: 2px;
    width: calc((100% - 4px) / var(--count));
    border-radius: 6px;
  }

  .seg-btn {
    position: relative;
    z-index: 1;
    height: 26px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 4px;
    padding: 0 6px;
    border-radius: 7px;
    font-size: 12px;
    font-weight: 500;
    color: var(--text-2);
    white-space: nowrap;
    overflow: hidden;
  }

  .seg.compact .seg-btn {
    height: 23px;
    font-size: 11px;
    padding: 0 4px;
  }

  .seg-btn:active {
    transform: none;
  }

  .seg-btn.active {
    color: var(--text-1);
    font-weight: 600;
  }

  .seg-label {
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .seg-badge {
    min-width: 15px;
    height: 15px;
    padding: 0 4px;
    border-radius: 99px;
    background: var(--accent-soft);
    color: var(--accent);
    font-size: 10px;
    font-weight: 600;
    display: inline-flex;
    align-items: center;
    justify-content: center;
  }
</style>
