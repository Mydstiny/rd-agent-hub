<script lang="ts">
  import { onDestroy, untrack } from 'svelte';
  import { fadeQuick, reducedMotion } from '../lib/motion';

  /**
   * Refresh as one shape that never cuts: the arrow's ring draws in to a short arc and turns while the work runs,
   * closes when it is done, a tick is drawn in its place, and the arrow draws itself again. The label shimmers
   * meanwhile. A failed run goes straight back to the arrow; the caller shows the error.
   */
  let {
    label,
    doneLabel,
    action,
    busy = false,
    className = 'link-action',
    size = 13,
    onbusychange,
  }: {
    label: string;
    doneLabel: string;
    /** Resolves to whether it worked. */
    action: () => Promise<boolean>;
    /** The same work started elsewhere. */
    busy?: boolean;
    className?: string;
    size?: number;
    onbusychange?: (busy: boolean) => void;
  } = $props();

  type Phase = 'idle' | 'busy' | 'done' | 'reset';
  /** Shorter work still shows as work instead of a flash. */
  const MIN_BUSY = 640;
  const DONE_HOLD = 1300;

  let phase = $state<Phase>('idle');
  let running = false;
  let alive = true;
  let timers: ReturnType<typeof setTimeout>[] = [];

  function later(fn: () => void, ms: number) {
    timers.push(setTimeout(fn, ms));
  }

  function clearTimers() {
    timers.forEach(clearTimeout);
    timers = [];
  }

  function start() {
    clearTimers();
    phase = 'busy';
    onbusychange?.(true);
  }

  /** The ring is put back unseen, then draws itself from nothing. */
  function redraw() {
    phase = 'reset';
    later(() => (phase = 'idle'), 40);
  }

  function finish(ok: boolean) {
    onbusychange?.(false);
    if (!ok) {
      redraw();
      return;
    }
    phase = 'done';
    later(redraw, DONE_HOLD);
  }

  async function run() {
    if (running || phase === 'busy') return;
    running = true;
    const began = performance.now();
    start();
    let ok = false;
    try {
      ok = await action();
    } catch {
      ok = false;
    }
    const left = MIN_BUSY - (performance.now() - began);
    if (left > 0 && !reducedMotion()) await new Promise((r) => setTimeout(r, left));
    running = false;
    if (alive) finish(ok);
  }

  $effect(() => {
    const outside = busy;
    untrack(() => {
      if (running) return;
      if (outside && phase !== 'busy') start();
      else if (!outside && phase === 'busy') {
        // Nobody pressed this button: back to the arrow without announcing a result.
        onbusychange?.(false);
        redraw();
      }
    });
  });

  onDestroy(() => {
    alive = false;
    clearTimers();
  });
</script>

<button
  type="button"
  class={`${className} refresh ${phase}`}
  aria-busy={phase === 'busy'}
  aria-label={label}
  onclick={run}
>
  <svg
    width={size}
    height={size}
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width="2"
    stroke-linecap="round"
    stroke-linejoin="round"
    aria-hidden="true"
  >
    <circle class="track" cx="12" cy="12" r="8" />
    <g class="rotor">
      <!-- Clockwise from 20° to the arrow head at 320°; the length is counted in hundredths of the ring. -->
      <circle class="arc" cx="12" cy="12" r="8" pathLength="100" transform="rotate(20 12 12)" />
      <path class="head" d="M13.8 6.2l4.4.7.2-4.4" />
    </g>
    <path class="tick" d="M6.5 12.6l3.8 3.8 7.4-8" pathLength="100" />
  </svg>
  <span class="labels" aria-live="polite">
    {#if phase === 'done'}
      <span class="label" in:fadeQuick={{ delay: 90 }} out:fadeQuick>{doneLabel}</span>
    {:else}
      <span class="label" class:shimmer={phase === 'busy'} in:fadeQuick={{ delay: 90 }} out:fadeQuick>{label}</span>
    {/if}
  </span>
</button>

<style>
  .refresh {
    gap: 5px;
  }
  .refresh:active:not(.busy) {
    transform: scale(0.96);
    transition-duration: var(--dur-instant);
  }
  .refresh.busy {
    cursor: default;
  }
  svg {
    flex: none;
    overflow: visible;
  }

  .track {
    opacity: 0;
    transition: opacity var(--dur-std) var(--ease-std);
  }
  .rotor {
    transform-origin: 12px 12px;
  }
  .arc {
    stroke-dasharray: 83 100;
    stroke-dashoffset: 0;
    transition:
      stroke-dasharray 460ms var(--ease-spring),
      stroke-dashoffset 460ms var(--ease-spring),
      opacity var(--dur-quick) var(--ease-std);
  }
  .head {
    transform-origin: 18.2px 6.9px;
    transition:
      opacity var(--dur-quick) var(--ease-std) 200ms,
      transform 320ms var(--ease-spring) 200ms;
  }
  .tick {
    stroke-dasharray: 100 100;
    stroke-dashoffset: 100;
    opacity: 0;
    transition: opacity var(--dur-quick) var(--ease-std);
  }

  /* Working: the ring gathers behind the arrow head and turns on a faint track. */
  .busy .track {
    opacity: 0.16;
  }
  .busy .arc {
    stroke-dasharray: 28 100;
    stroke-dashoffset: -55;
  }
  .busy .head,
  .done .head,
  .reset .head {
    opacity: 0;
    transform: scale(0.4);
    transition-delay: 0ms;
  }
  .busy .rotor,
  .done .rotor {
    animation: turn 1050ms linear infinite;
  }

  /* Done: the ring closes and gives way to the tick. */
  .done .arc {
    stroke-dasharray: 100 100;
    stroke-dashoffset: -55;
    opacity: 0;
    transition:
      stroke-dasharray 300ms var(--ease-spring),
      opacity var(--dur-std) var(--ease-std) 180ms;
  }
  .done .tick {
    opacity: 1;
    stroke-dashoffset: 0;
    transition:
      stroke-dashoffset 380ms var(--ease-spring) 220ms,
      opacity 1ms linear 220ms;
  }
  .done {
    color: var(--text-1);
  }

  .reset .arc {
    stroke-dasharray: 0 100;
    opacity: 0;
    transition: none;
  }

  @keyframes turn {
    to {
      transform: rotate(360deg);
    }
  }

  /* Both labels share one cell, so the button never changes width between them. */
  .labels {
    display: inline-grid;
    justify-items: start;
  }
  .label {
    grid-area: 1 / 1;
  }

  @media (prefers-reduced-motion: reduce) {
    .busy .rotor,
    .done .rotor {
      animation: none;
    }
    .arc,
    .done .arc,
    .done .tick,
    .head {
      transition: opacity var(--dur-quick) var(--ease-std);
    }
  }
</style>
