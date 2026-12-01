<script lang="ts">
  import { untrack } from 'svelte';
  import { Tween } from 'svelte/motion';
  import { DUR, expoOut, reducedMotion } from '../lib/motion';

  /**
   * Counts smoothly to every new value (exponential ease-out, interruptible: a change mid-count
   * re-targets from wherever the number is). The first render shows the value directly, so data
   * that is merely loading never "counts up" from zero. Reduced motion: values swap instantly.
   */
  let {
    value,
    format = (n: number) => String(Math.round(n)),
    duration = DUR.count,
    className = '',
  }: {
    value: number;
    format?: (n: number) => string;
    duration?: number;
    className?: string;
  } = $props();

  const tween = new Tween(untrack(() => value), { duration: 0 });
  let bumped = $state<'up' | 'down' | null>(null);
  let bumpTimer: ReturnType<typeof setTimeout> | null = null;

  $effect(() => {
    const next = value;
    const prev = untrack(() => tween.target);
    if (next === prev) return;
    const reduced = reducedMotion();
    void tween.set(next, { duration: reduced ? 0 : duration, easing: expoOut });
    if (!reduced) {
      bumped = next > prev ? 'up' : 'down';
      if (bumpTimer) clearTimeout(bumpTimer);
      bumpTimer = setTimeout(() => (bumped = null), duration);
    }
  });
</script>

<span
  class="anum tnum {className}"
  class:up={bumped === 'up'}
  class:down={bumped === 'down'}
  aria-live="off">{format(tween.current)}</span
>

<style>
  .anum {
    display: inline-block;
    font-variant-numeric: tabular-nums;
    transition: transform var(--dur-quick) var(--ease-spring);
  }
  /* A 1.5px nudge in the direction of change while it counts; settles back on a spring. */
  .anum.up {
    animation: nudgeUp var(--dur-value) var(--ease-out);
  }
  .anum.down {
    animation: nudgeDown var(--dur-value) var(--ease-out);
  }
  @keyframes nudgeUp {
    30% {
      transform: translateY(-1.5px);
    }
  }
  @keyframes nudgeDown {
    30% {
      transform: translateY(1.5px);
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .anum.up,
    .anum.down {
      animation: none;
    }
  }
</style>
