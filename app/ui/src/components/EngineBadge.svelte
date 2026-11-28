<script lang="ts">
  import { visualFor } from '../lib/engineGlyphs';

  let {
    engineId,
    size = 30,
    running = false,
    dimmed = false,
  }: {
    engineId: string;
    size?: number;
    running?: boolean;
    dimmed?: boolean;
  } = $props();

  let vis = $derived(visualFor(engineId));
</script>

<span
  class="engine-badge"
  class:running
  class:dimmed
  style={`--size: ${size}px; --accent-light: ${vis.light}; --accent-dark: ${vis.dark};`}
>
  {#if vis.kind === 'text'}
    <span class="badge-text mono">{vis.text}</span>
  {:else}
    <svg viewBox="0 0 24 24" class="badge-svg" aria-hidden="true">
      {#if vis.circle}
        <circle cx={vis.circle.cx} cy={vis.circle.cy} r={vis.circle.r} fill="currentColor" />
      {/if}
      {#each vis.paths ?? [] as d}
        <path
          {d}
          stroke="currentColor"
          stroke-width="2.1"
          stroke-linecap="round"
          stroke-linejoin="round"
          fill="none"
        />
      {/each}
    </svg>
  {/if}
</span>

<style>
  .engine-badge {
    width: var(--size);
    height: var(--size);
    border-radius: 8px;
    background: var(--surface);
    border: 0.5px solid var(--border);
    color: var(--accent-light);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
    position: relative;
    transition:
      border-color var(--dur-std) var(--ease-std),
      box-shadow var(--dur-std) var(--ease-std),
      opacity var(--dur-std) var(--ease-std);
  }
  @media (prefers-color-scheme: dark) {
    .engine-badge {
      color: var(--accent-dark);
    }
  }
  .engine-badge.running {
    border-color: color-mix(in srgb, currentColor 38%, transparent);
    box-shadow: 0 0 0 2px color-mix(in srgb, currentColor 14%, transparent);
  }
  .engine-badge.dimmed {
    opacity: 0.45;
  }
  .badge-text {
    font-size: calc(var(--size) * 0.43);
    font-weight: 700;
    letter-spacing: -0.04em;
    line-height: 1;
  }
  .badge-svg {
    width: calc(var(--size) * 0.54);
    height: calc(var(--size) * 0.54);
  }
</style>
